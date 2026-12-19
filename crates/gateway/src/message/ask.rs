//! Ask uses the normal turn owner, cancellation and history, but never opens
//! an agent session. Each CLI invocation owns a private, disposable process.
use super::{
    MessageProcessor,
    turn_handlers::cli_launch::{LaunchJob, Preparation},
};
use crate::cli_runtime::acp_provider::AcpSummaryService;
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use pioneer_cli_agent_runtime::process::SensitiveEnvironment;
use pioneer_cli_agent_runtime::{
    claude::service::{ClaudeService, ClaudeServiceConfig, ClaudeServiceRequest},
    codex::service::{CodexService, CodexServiceConfig, CodexServiceRequest},
};
use pioneer_config::{
    EffectiveGatewayCliAgentRuntimeInstanceConfig as Instance,
    GatewayCliAgentRuntimeKindConfig as Kind,
};
use pioneer_protocol::{
    AcpAgent, TurnSecurityBackendSnapshot, TurnSecurityExecutionBackendKind as Backend,
};
use pioneer_provider::{
    AttachmentDataSource, ChatRequest, ChatResponse, InputTypeSupport, MessageContentPart as Part,
    Provider, ProviderCapabilities, ProviderTermination, ReasoningConfig, StreamChunk, TokenUsage,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

#[derive(Clone)]
struct AskCli {
    processor: Weak<MessageProcessor>,
    workspace: String,
    id: String,
    backend: Backend,
    pending: Arc<std::sync::Mutex<Option<LaunchJob>>>,
}

pub(super) fn provider(
    processor: Weak<MessageProcessor>,
    target: Option<(&str, &str)>,
    workspace: &str,
    provider: &str,
    backend: &TurnSecurityBackendSnapshot,
) -> Result<Arc<dyn Provider>> {
    let id = backend
        .provider
        .as_deref()
        .context("Missing Ask CLI selection")?;
    ensure!(
        provider == super::turn_handlers::cli_runtime_provider_key(id),
        "Ask provider differs from its authorized CLI"
    );
    let actual = processor
        .upgrade()
        .context("Ask service is shutting down")?;
    instance(&actual, id, backend.execution_backend)?;
    // Context capture only inspects capabilities. The actual executor gets
    // exclusive ownership before acknowledging its start to the Gateway.
    let pending = target
        .and_then(|(thread, turn)| actual.turn_preparation.take_target(workspace, thread, turn));
    let adapter = AskCli {
        pending: Arc::new(std::sync::Mutex::new(pending)),
        processor,
        workspace: workspace.into(),
        id: id.into(),
        backend: backend.execution_backend,
    };
    Ok(Arc::new(adapter))
}

fn instance(processor: &MessageProcessor, id: &str, backend: Backend) -> Result<Instance> {
    ensure!(
        processor.cli_runtime_manager.is_some(),
        "CLI runtime execution is disabled"
    );
    let instance = processor
        .load_cli_runtime_instances()?
        .into_iter()
        .find(|entry| entry.id == id && entry.enabled)
        .context("Selected Ask CLI instance is unavailable")?;
    match (backend, instance.kind) {
        (Backend::ClaudeCli, Kind::Claude) | (Backend::CodexCli, Kind::Codex) => {}
        (Backend::AcpCli, Kind::Acp) => ensure!(
            matches!(
                AcpAgent::from_executable(&instance.binary_path),
                Some(AcpAgent::GROK | AcpAgent::ANTIGRAVITY)
            ),
            "This ACP adapter cannot disable all tools for Ask. Choose an API model."
        ),
        // V2 imports profile plugins and shell instructions even in its deny-all session.
        (Backend::OpenCodeCli, Kind::OpenCode) => {
            bail!("OpenCode cannot disable all tools for Ask. Choose an API model.")
        }
        _ => bail!("Selected Ask CLI instance changed kind"),
    }
    Ok(instance)
}

fn ask_instructions(system: &str) -> String {
    format!(
        "{system}\nThe input is a JSON conversation in chronological order. Reply to the last user message. Attachment numbers are one-based."
    )
}

enum AskProcess {
    Codex(CodexService),
    Claude(ClaudeService),
    Acp(AcpSummaryService),
}

pub(super) struct PreparedAsk {
    instance: Instance,
    environment: SensitiveEnvironment,
    home: String,
    model: String,
    effort: Option<String>,
    process: AskProcess,
}

pub(super) async fn prestart(
    processor: &MessageProcessor,
    workspace: &str,
    id: &str,
    backend: Backend,
    model: String,
    effort: Option<String>,
) -> Result<PreparedAsk> {
    let instance = instance(processor, id, backend)?;
    ensure!(!model.trim().is_empty(), "Missing Ask model");
    let proxy = processor
        .prepare_cli_runtime_proxy_url(workspace, id)
        .await?;
    let environment = crate::cli_runtime::config::proxy_env(proxy.as_deref());
    let home = crate::cli_runtime::config::service_home(&instance)?;
    let process = match instance.kind {
        Kind::Codex => {
            let mut service = CodexService::for_ask(
                CodexServiceConfig {
                    executable: instance.binary_path.clone(),
                    home_path: home.clone(),
                    environment: environment.clone(),
                },
                Vec::new(),
            );
            service.prestart_ask(&CodexServiceRequest {
                model: model.clone(),
                effort: effort.clone(),
                instructions: ask_instructions(pioneer_agent::ASK_INSTRUCTIONS),
                input: String::new(),
            })?;
            AskProcess::Codex(service)
        }
        Kind::Claude => {
            // The stream-json envelope accepts both text and media without
            // changing argv once the attachment budget is known.
            let mut service = ClaudeService::for_ask(
                ClaudeServiceConfig {
                    executable: instance.binary_path.clone(),
                    config_dir: home.clone(),
                    environment: environment.clone(),
                },
                true,
                None,
            );
            service.prestart_ask(&ClaudeServiceRequest {
                model: model.clone(),
                effort: effort.clone(),
                instructions: ask_instructions(pioneer_agent::ASK_INSTRUCTIONS),
                input: String::new(),
                output_cap: 8192,
            })?;
            AskProcess::Claude(service)
        }
        Kind::Acp => {
            let service = AcpSummaryService::new(instance.clone(), environment.clone());
            service
                .prestart_ask(
                    &model,
                    Duration::from_millis(instance.request_timeout_ms.max(1)),
                )
                .await?;
            AskProcess::Acp(service)
        }
        Kind::OpenCode => bail!("OpenCode cannot disable all tools for Ask. Choose an API model."),
    };
    Ok(PreparedAsk {
        instance,
        environment,
        home,
        model,
        effort,
        process,
    })
}

struct Transcript {
    text: String,
    images: Vec<Vec<u8>>,
    claude_media: Vec<Value>,
}

fn transcript(request: &ChatRequest, backend: Backend) -> Result<Transcript> {
    ensure!(
        request.tools.is_none()
            && request.tool_declarations.is_none()
            && request.tool_choice.is_none(),
        "Ask does not accept tools"
    );
    let mut messages = Vec::new();
    let mut images = Vec::new();
    let mut claude_media = Vec::new();
    for message in &request.messages {
        let mut content = vec![json!(message.content)];
        for part in &message.content_parts {
            let attachment = match part {
                Part::Text { text } => {
                    content.push(json!(text));
                    continue;
                }
                Part::File { file } => file,
                Part::Image { image } => image,
                _ => bail!(
                    "Ask CLI cannot accept audio or video. Choose an API model supporting this format."
                ),
            };
            // Only bytes pinned by the provider's input budget may cross the process boundary.
            let AttachmentDataSource::Bytes { base64_data } = &attachment.source else {
                bail!("Upload your file before sending it to Ask");
            };
            let mime = attachment.mime_type.as_str();
            let index = match (backend, part, mime) {
                (
                    Backend::ClaudeCli,
                    Part::Image { .. },
                    "image/png" | "image/jpeg" | "image/gif" | "image/webp",
                )
                | (Backend::ClaudeCli, Part::File { .. }, "application/pdf") => {
                    let kind = if mime == "application/pdf" {
                        "document"
                    } else {
                        "image"
                    };
                    claude_media.push(json!({"type":kind,"source":{"type":"base64","media_type":mime,"data":base64_data}}));
                    claude_media.len()
                }
                (
                    Backend::CodexCli,
                    Part::Image { .. },
                    "image/png" | "image/jpeg" | "image/webp",
                ) => {
                    images.push(STANDARD.decode(base64_data)?);
                    images.len()
                }
                (_, Part::File { .. }, _)
                    if mime.starts_with("text/")
                        || matches!(mime, "application/json" | "application/xml") =>
                {
                    let text = String::from_utf8(STANDARD.decode(base64_data)?)
                        .context("Ask requires UTF-8 text attachments")?;
                    content.push(json!({"file":attachment.name, "text":text}));
                    continue;
                }
                _ => bail!(
                    "This Ask model cannot accept {mime}. Choose an API model supporting this format."
                ),
            };
            content.push(json!({"attachment":index, "name":attachment.name}));
        }
        messages.push(json!({"role":message.role, "name":message.name, "content":content}));
    }
    Ok(Transcript {
        text: serde_json::to_string(&messages)?,
        images,
        claude_media,
    })
}

#[async_trait]
impl Provider for AskCli {
    fn name(&self) -> &str {
        match self.backend {
            Backend::CodexCli => "openai-codex",
            Backend::ClaudeCli => "anthropic",
            _ => "acp",
        }
    }

    fn usage_api(&self) -> &'static str {
        match self.backend {
            Backend::CodexCli => "codex_exec_json",
            Backend::ClaudeCli => "claude_print_json",
            _ => "acp_stdio",
        }
    }

    fn capabilities(&self) -> ProviderCapabilities {
        let mut capabilities = ProviderCapabilities::default();
        capabilities.streaming = matches!(self.backend, Backend::ClaudeCli | Backend::AcpCli);
        capabilities.input_types =
            pioneer_provider::ProviderInputCapabilities::disabled_for_all_file_types();
        capabilities.input_types.file = InputTypeSupport::native_inline_only();
        if matches!(self.backend, Backend::ClaudeCli | Backend::CodexCli) {
            capabilities.vision = true;
            capabilities.input_types.image = InputTypeSupport::native_inline_only();
        }
        capabilities
    }

    async fn prepare_input_budget(
        &self,
        request: ChatRequest,
    ) -> Result<pioneer_provider::attachments::PreparedInputBudget> {
        pioneer_provider::attachments::prepare_ask_cli_input(
            &self.workspace,
            &self.id,
            self.name(),
            &self.capabilities(),
            request,
        )
        .await
    }

    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse> {
        self.complete(request, None).await
    }

    async fn stream_chat(
        &self,
        request: ChatRequest,
    ) -> Result<futures_util::stream::BoxStream<'static, Result<StreamChunk>>> {
        let service = self.clone();
        Ok(Box::pin(async_stream::try_stream! {
            // Poll the process in the response stream. Dropping the stream on
            // Stop drops the entire invocation, including its process owner.
            let (sender, mut receiver) = tokio::sync::mpsc::channel::<String>(16);
            let completion = service.complete(request, Some(sender));
            tokio::pin!(completion);
            let mut text = String::new();
            let result = loop {
                let delta = tokio::select! {
                    Some(delta) = receiver.recv() => delta,
                    result = &mut completion => break result,
                };
                text.push_str(&delta);
                yield StreamChunk::delta(delta);
            };
            let response = result?;
            while let Ok(delta) = receiver.try_recv() {
                text.push_str(&delta);
                yield StreamChunk::delta(delta);
            }
            let tail = response.text.strip_prefix(text.as_str()).context("CLI final answer differs from streamed Ask text")?;
            if !tail.is_empty() {
                yield StreamChunk::delta(tail);
            }
            let mut last = StreamChunk::final_chunk_with(response.termination);
            last.usage = response.usage;
            yield last;
        }))
    }
}

impl AskCli {
    async fn complete(
        &self,
        request: ChatRequest,
        deltas: Option<tokio::sync::mpsc::Sender<String>>,
    ) -> Result<ChatResponse> {
        let processor = self
            .processor
            .upgrade()
            .context("Ask service is shutting down")?;
        let job = self.pending.lock().expect("Ask launch poisoned").take();
        let prepared = if let Some(mut job) = job {
            match pioneer_observability::turn_startup::time_current_stage(
                pioneer_observability::turn_startup::Stage::CliJoin,
                job.join(),
            )
            .await
            .ok()
            .flatten()
            {
                Some(Preparation::Ask(ready)) => Some(*ready),
                _ => None,
            }
        } else {
            None
        };
        let instance = instance(&processor, &self.id, self.backend)?;
        let proxy = processor
            .prepare_cli_runtime_proxy_url(&self.workspace, &instance.id)
            .await?;
        let environment = crate::cli_runtime::config::proxy_env(proxy.as_deref());
        let home = crate::cli_runtime::config::service_home(&instance)?;
        let timeout = Duration::from_millis(instance.request_timeout_ms.max(1));
        let Transcript {
            text: input,
            images,
            mut claude_media,
        } = transcript(&request, self.backend)?;
        let prompt = request
            .compiled_prompt
            .context("Missing Ask instructions")?;
        let instructions = ask_instructions(&prompt.full_system_text);
        let effort = match request.reasoning {
            Some(ReasoningConfig::Effort(effort)) => Some(effort.as_str().to_owned()),
            _ => None,
        };
        let model = request.model;
        let prepared = prepared
            .filter(|ready| {
                ready.instance == instance && ready.environment == environment && ready.home == home
                && ready.model == model && ready.effort == effort
                && prompt.full_system_text == pioneer_agent::ASK_INSTRUCTIONS
                && (instance.kind != Kind::Claude || request.max_tokens.unwrap_or(8192) == 8192)
                // Codex needs a path per approved image in the exec arguments.
                && images.is_empty()
            })
            .map(|ready| ready.process);
        let (text, input_tokens, output_tokens, raw) = match instance.kind {
            Kind::Codex => {
                let service = match prepared {
                    Some(AskProcess::Codex(service)) => service,
                    _ => CodexService::for_ask(
                        CodexServiceConfig {
                            executable: instance.binary_path,
                            home_path: home,
                            environment,
                        },
                        images,
                    ),
                };
                let result = service.summarize(CodexServiceRequest {
                    model: model.clone(), effort, instructions, input,
                }, timeout).await.context("Codex could not complete the isolated Ask request. Choose an API model if your CLI does not support isolation.")?;
                (
                    result.text,
                    result.input_tokens,
                    result.output_tokens,
                    result.observed_usage,
                )
            }
            Kind::Claude => {
                let structured = prepared.is_some() || !claude_media.is_empty();
                let input = if structured {
                    claude_media.push(json!({"type":"text","text":input}));
                    format!(
                        "{}\n",
                        json!({"type":"user","message":{"role":"user","content":claude_media}})
                    )
                } else {
                    input
                };
                let service = match prepared {
                    Some(AskProcess::Claude(service)) => service.with_ask_deltas(deltas),
                    _ => ClaudeService::for_ask(
                        ClaudeServiceConfig {
                            executable: instance.binary_path,
                            config_dir: home,
                            environment,
                        },
                        structured,
                        deltas,
                    ),
                };
                let result = service
                    .summarize(
                        ClaudeServiceRequest {
                            model: model.clone(),
                            effort,
                            instructions,
                            input,
                            output_cap: u64::from(request.max_tokens.unwrap_or(8192)),
                        },
                        timeout,
                    )
                    .await?;
                (
                    result.text,
                    result.input_tokens,
                    result.output_tokens,
                    result.observed_usage,
                )
            }
            Kind::Acp => {
                let service = match prepared {
                    Some(AskProcess::Acp(service)) => service,
                    _ => AcpSummaryService::new(instance, environment),
                }
                .with_ask_deltas(deltas);
                let result = service
                    .summarize(&model, effort.as_deref(), &instructions, input, timeout)
                    .await?;
                (
                    result.text,
                    result.usage["input_tokens"].as_u64(),
                    result.usage["output_tokens"].as_u64(),
                    result.usage,
                )
            }
            Kind::OpenCode => {
                bail!("OpenCode cannot disable all tools for Ask. Choose an API model.")
            }
        };
        Ok(ChatResponse {
            text,
            messages: Vec::new(),
            termination: ProviderTermination::Complete,
            tool_calls: Vec::new(),
            provider_replay_state: None,
            reasoning_content: None,
            usage: Some(TokenUsage {
                input_tokens,
                output_tokens,
                raw_usage: Some(raw),
                provider: Some(self.name().into()),
                model: Some(model),
                api: Some(self.usage_api().into()),
                ..Default::default()
            }),
        })
    }
}
