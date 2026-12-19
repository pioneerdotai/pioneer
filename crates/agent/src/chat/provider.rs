use super::{AgentRoundResponse, ChatTurnError};
use crate::AgentEventHub;
use futures_util::{Stream, StreamExt};
use pioneer_protocol::{
    AgentDurableEvent, AgentProgressEvent, ItemCompletedNotification, ItemDeltaNotification,
    ItemStartedNotification, ProviderFailureClass, ProviderFailureDetails, ProviderFailureStage,
    ProviderTransportKind, TurnItem, TurnItemType,
};
use pioneer_provider::failure::{
    classify_http_error_body_too_large, classify_provider_failure_class, extract_provider_code,
    extract_retry_after_ms,
};
use pioneer_provider::{
    ChatRequest, Provider, ProviderFailureClassification, ProviderMessageBoundary,
    ProviderMessageCollector, ProviderResponseLimits, ProviderResponseTooLarge,
    ProviderRoundUiCopy, ProviderTermination, ProviderTimeoutPolicy, ProviderToolCall, StreamChunk,
    TokenUsage,
};
use std::sync::Arc;
use std::time::Instant;

/// Request-local UI ownership. Only resolved commentary End creates a
/// completed-copy relation. Text previews use the existing lossy progress lane:
/// they are never canonical items, ACKs, history, or semantic phase evidence.
#[derive(Default)]
struct CommentaryUi {
    ids: Vec<(pioneer_provider::ProviderMessageId, String, bool)>,
    copies: Vec<ProviderRoundUiCopy>,
    previews: bool,
}
impl CommentaryUi {
    async fn push(
        &mut self,
        chunk: &StreamChunk,
        collector: &ProviderMessageCollector,
        workspace: &str,
        thread: &str,
        turn: &str,
        events: &AgentEventHub,
    ) -> Result<(), ChatTurnError> {
        let Some(meta) = &chunk.message else {
            return Ok(());
        };
        if meta.boundary == ProviderMessageBoundary::StartProvisional {
            self.previews = true;
        }
        let commentary = meta.phase == Some(pioneer_protocol::AgentMessagePhase::Commentary);
        if matches!(
            meta.boundary,
            ProviderMessageBoundary::Start | ProviderMessageBoundary::StartProvisional
        ) {
            self.ids
                .push((meta.id, super::generate_id(super::TURN_ITEM_ID_LEN), false));
        }
        if !commentary && !self.previews {
            return Ok(());
        }
        let index = self
            .ids
            .iter()
            .position(|(id, _, _)| *id == meta.id)
            .expect("validated message start");
        let id = self.ids[index].1.clone();
        let text = &collector
            .messages()
            .iter()
            .find(|message| message.id == meta.id)
            .expect("validated message")
            .text;
        if !commentary {
            if meta.boundary == ProviderMessageBoundary::Delta && !chunk.delta.is_empty() {
                // Use real append deltas on a separate progress key from the
                // eventual canonical commentary. Generic progress already has
                // bounded UTF-8 coalescing/fanout; no prefix is hidden in payload.
                super::emit_progress_event(
                    events,
                    AgentProgressEvent::ItemDelta {
                        notification: ItemDeltaNotification {
                            workspace_id: workspace.into(),
                            thread_id: thread.into(),
                            turn_id: turn.into(),
                            item_id: id,
                            delta: chunk.delta.clone(),
                            stream: Some(pioneer_protocol::ItemDeltaStream::Generic),
                            payload: Some(
                                serde_json::json!({"runtimeDeltaKind":"provider_message_preview"}),
                            ),
                            markdown: None,
                            markdown_version: None,
                        },
                    },
                )
                .await?;
            }
            return Ok(());
        }
        let was_started = self.ids[index].2;
        if !was_started {
            // An unresolved empty item is never made into empty commentary.
            if text.is_empty() && (self.previews || meta.boundary != ProviderMessageBoundary::Start)
            {
                return Ok(());
            }
            self.ids[index].2 = true;
            super::emit_durable_event(
                events,
                AgentDurableEvent::ItemStarted {
                    notification: ItemStartedNotification {
                        workspace_id: workspace.into(),
                        thread_id: thread.into(),
                        turn_id: turn.into(),
                        item: TurnItem::AgentMessage {
                            id: id.clone(),
                            text: text.clone(),
                            phase: pioneer_protocol::AgentMessagePhase::Commentary,
                            markdown: None,
                            markdown_version: None,
                        },
                    },
                },
            )
            .await?;
        }
        if meta.boundary == ProviderMessageBoundary::Delta && was_started {
            super::emit_progress_event(
                events,
                AgentProgressEvent::ItemDelta {
                    notification: ItemDeltaNotification {
                        workspace_id: workspace.into(),
                        thread_id: thread.into(),
                        turn_id: turn.into(),
                        item_id: id.clone(),
                        delta: chunk.delta.clone(),
                        stream: Some(pioneer_protocol::ItemDeltaStream::AgentMessage),
                        payload: None,
                        markdown: None,
                        markdown_version: None,
                    },
                },
            )
            .await?;
        }
        if meta.boundary == ProviderMessageBoundary::End {
            let item = TurnItem::AgentMessage {
                id,
                text: text.clone(),
                phase: pioneer_protocol::AgentMessagePhase::Commentary,
                markdown: None,
                markdown_version: None,
            };
            let copy = ProviderRoundUiCopy::from_item(&item).expect("commentary item");
            super::emit_durable_event(
                events,
                AgentDurableEvent::ItemCompleted {
                    notification: ItemCompletedNotification {
                        workspace_id: workspace.into(),
                        thread_id: thread.into(),
                        turn_id: turn.into(),
                        item,
                    },
                },
            )
            .await?;
            self.copies.push(copy);
        }
        Ok(())
    }
    async fn response(
        &mut self,
        response: &pioneer_provider::ChatResponse,
        workspace: &str,
        thread: &str,
        turn: &str,
        events: &AgentEventHub,
    ) -> Result<(), ChatTurnError> {
        let mut collector = ProviderMessageCollector::default();
        for message in &response.messages {
            for boundary in [
                ProviderMessageBoundary::Start,
                ProviderMessageBoundary::Delta,
                ProviderMessageBoundary::End,
            ] {
                let mut chunk = StreamChunk::delta(if boundary == ProviderMessageBoundary::Delta {
                    message.text.as_str()
                } else {
                    ""
                });
                chunk.message = Some(pioneer_provider::ProviderMessageMetadata {
                    id: message.id,
                    phase: message.phase.clone(),
                    boundary,
                });
                collector.push(&chunk).map_err(|_| {
                    ChatTurnError::Terminal("invalid provider message lifecycle".into())
                })?;
                self.push(&chunk, &collector, workspace, thread, turn, events)
                    .await?;
            }
        }
        Ok(())
    }
}

fn validate_messages(response: &pioneer_provider::ChatResponse) -> Result<(), ChatTurnError> {
    ProviderMessageCollector::validate_response(response)
        .map_err(|_| ChatTurnError::Terminal("invalid provider message projection".into()))
}
fn push_message(
    collector: &mut ProviderMessageCollector,
    chunk: &StreamChunk,
) -> Result<(), ChatTurnError> {
    collector.push(chunk).map_err(|_| {
        ChatTurnError::Terminal("invalid or oversized provider message lifecycle".into())
    })
}
fn validate_collected_retained(
    collector: &ProviderMessageCollector,
    text: &str,
    reasoning: &str,
    calls: &[ProviderToolCall],
    replay: Option<&pioneer_provider::ProviderReplayState>,
    copies: &[ProviderRoundUiCopy],
) -> Result<(), ChatTurnError> {
    let retained = collector
        .retained_bytes()
        .saturating_add(text.len())
        .saturating_add(reasoning.len())
        .saturating_add(
            calls
                .iter()
                .map(|c| c.id.len() + c.name.len() + c.arguments.len())
                .sum::<usize>(),
        )
        .saturating_add(replay.map_or(0, |s| s.payload.to_string().len()))
        .saturating_add(
            copies
                .iter()
                .map(|c| c.turn_item_id.len() + c.content_sha256.len() + 64)
                .sum::<usize>(),
        );
    ProviderResponseLimits::default()
        .validate_retained_bytes(retained)
        .map_err(|_| ChatTurnError::Terminal("provider retained response limit exceeded".into()))
}
fn finish_messages(collector: &ProviderMessageCollector) -> Result<(), ChatTurnError> {
    collector
        .finish()
        .map_err(|_| ChatTurnError::Terminal("unfinished provider message".into()))
}

struct NativeProviderRoundMetric {
    started: Instant,
    finished: bool,
}

impl NativeProviderRoundMetric {
    fn start() -> Self {
        Self {
            started: Instant::now(),
            finished: false,
        }
    }

    fn finish(&mut self, outcome: pioneer_observability::NativeLifecycleOutcome) {
        self.finished = true;
        pioneer_observability::record_native_lifecycle_event(
            pioneer_observability::NativeLifecycleEventMetric {
                stage: pioneer_observability::NativeLifecycleStage::ProviderRound,
                outcome,
                provider_class: pioneer_observability::NativeProviderClass::Api,
                elapsed: Some(self.started.elapsed()),
            },
        );
    }
}

impl Drop for NativeProviderRoundMetric {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(pioneer_observability::NativeLifecycleOutcome::Failed);
        }
    }
}

#[derive(Clone, Copy)]
struct FailureTarget<'a> {
    item_id: &'a str,
    item_type: TurnItemType,
}

impl<'a> FailureTarget<'a> {
    fn new(item_id: &'a str, item_type: TurnItemType) -> Self {
        Self { item_id, item_type }
    }
}

fn total_token_usage(usage: Option<&TokenUsage>) -> Option<u64> {
    let usage = usage?;
    usage.input_tokens?.checked_add(usage.output_tokens?)
}

fn bind_replay_to_response_target(
    replay: &mut Option<pioneer_provider::ProviderReplayState>,
    provider: &str,
    model: &str,
) {
    if let Some(replay) = replay.as_mut()
        && replay.provider == provider
    {
        replay.model = Some(model.to_owned());
    }
}

pub(super) fn history_text(text: &str, messages: &[pioneer_provider::ProviderMessage]) -> String {
    if messages.is_empty() {
        return text.to_owned();
    }
    messages
        .iter()
        .map(|message| {
            if message.phase == Some(pioneer_protocol::AgentMessagePhase::Commentary) {
                format!("[Assistant commentary]\n{}", message.text)
            } else {
                message.text.clone()
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}
pub(super) fn reasoning_copy(id: &str, reasoning: &str) -> Option<ProviderRoundUiCopy> {
    if reasoning.is_empty() {
        return None;
    }
    ProviderRoundUiCopy::from_item(&TurnItem::Reasoning {
        id: id.into(),
        summary: Vec::new(),
        content: vec![reasoning.into()],
    })
}
pub(super) fn final_copy(id: &str, text: &str) -> ProviderRoundUiCopy {
    ProviderRoundUiCopy::from_item(&TurnItem::AgentMessage {
        id: id.into(),
        text: text.into(),
        phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
        markdown: None,
        markdown_version: None,
    })
    .expect("final copy")
}
pub(super) async fn persist_completed_response(
    events: &AgentEventHub,
    thread: &str,
    turn: &str,
    envelope: &pioneer_provider::CanonicalProviderRoundEnvelope,
) -> Result<(), ChatTurnError> {
    super::persist_provider_history_message(events, thread, turn, &envelope.round_id, envelope)
        .await
}
fn completed_envelope(
    round_id: String,
    text: String,
    reasoning: &str,
    replay: Option<&pioneer_provider::ProviderReplayState>,
    copies: Vec<ProviderRoundUiCopy>,
) -> pioneer_provider::CanonicalProviderRoundEnvelope {
    let mut message = pioneer_provider::ChatMessage::assistant(text);
    message.reasoning_content = (!reasoning.is_empty()).then(|| reasoning.into());
    message.provider_replay_state = replay.cloned();
    pioneer_provider::CanonicalProviderRoundEnvelope {
        ui_copies: Some(copies),
        version: 1,
        round_id,
        termination: ProviderTermination::Complete,
        message,
        calls: vec![],
    }
}

/// Persist the provider accumulator, including opaque state absent from UI text.
/// This acknowledged observation precedes failure/recovery and never becomes an
/// executable assistant/tool round. Cancellation still drops this owned future.
#[allow(clippy::too_many_arguments)]
async fn persist_failed_provider_observation(
    events: &AgentEventHub,
    thread: &str,
    turn: &str,
    item: &str,
    text: &str,
    reasoning: &str,
    calls: &[ProviderToolCall],
    replay: Option<&pioneer_provider::ProviderReplayState>,
    copies: &[ProviderRoundUiCopy],
) -> Result<(), ChatTurnError> {
    if text.is_empty() && reasoning.is_empty() && calls.is_empty() && replay.is_none() {
        return Ok(());
    }
    let mut message = pioneer_provider::ChatMessage::assistant(text);
    message.reasoning_content = (!reasoning.is_empty()).then(|| reasoning.to_owned());
    message.tool_calls = (!calls.is_empty()).then(|| calls.to_vec());
    message.provider_replay_state = replay.cloned();
    super::persist_provider_history_message(
        events,
        thread,
        turn,
        item,
        &pioneer_provider::CanonicalProviderRoundEnvelope {
            ui_copies: Some(copies.to_vec()),
            version: 1,
            round_id: item.into(),
            termination: ProviderTermination::ProviderError,
            message,
            calls: Vec::new(),
        },
    )
    .await
}

fn observe_startup_request(turn_id: &str, provider: &dyn Provider) {
    // CLI-backed Ask marks dispatch at the adapter's first prompt write.
    if pioneer_observability::turn_startup::active()
        && !matches!(
            provider.usage_api(),
            "codex_exec_json" | "claude_print_json" | "acp_stdio"
        )
    {
        pioneer_observability::turn_startup::dispatched(turn_id);
    }
}

async fn request_agent_round_observed(
    provider: &Arc<dyn Provider>,
    request: ChatRequest,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    thinking_item_id: &str,
    force_non_stream: bool,
    provider_timeout_policy: ProviderTimeoutPolicy,
    event_tx: &AgentEventHub,
    observation: &ProviderAttemptObservation,
) -> Result<AgentRoundResponse, ChatTurnError> {
    let provider_timeout_policy =
        provider_timeout_policy.for_service_mode(request.service_mode.as_ref());
    observe_startup_request(turn_id, provider.as_ref());
    let mut lifecycle_metric = NativeProviderRoundMetric::start();
    if provider.capabilities().streaming && !force_non_stream {
        let provider_name = provider.name().to_owned();
        let model_name = request.model.clone();

        let target = FailureTarget::new(thinking_item_id, TurnItemType::Reasoning);
        let pioneer_provider::ProviderStream {
            mut stream,
            diagnostics,
            message_delivery,
        } = {
            let _startup_part = pioneer_observability::turn_startup::stage(
                turn_id,
                pioneer_observability::turn_startup::Stage::ProviderConnect,
            );
            provider
                .stream_chat_with_diagnostics(request)
                .await
                .map_err(|error| {
                    observation.observe_error(&error);
                    adapter_error_for_target(
                        target,
                        provider.as_ref(),
                        model_name.as_str(),
                        ProviderTransportKind::Stream,
                        ProviderFailureStage::Connect,
                        "provider stream error",
                        &error,
                    )
                })?
        };

        let mut full_text = String::new();
        let mut message_collector = ProviderMessageCollector::default();
        let mut commentary_ui = CommentaryUi {
            previews: message_delivery == pioneer_provider::ProviderMessageDelivery::Provisional,
            ..Default::default()
        };
        let mut full_reasoning = String::new();
        let mut tool_calls = Vec::new();
        let mut provider_replay_state = None;
        let mut termination = None;
        let mut usage: Option<pioneer_provider::TokenUsage> = None;
        let mut seen_any_chunk = false;
        let mut content_deadline = None;
        let response_limits = ProviderResponseLimits::default();

        let received = async {
            while let Some(mut chunk) = read_next_stream_chunk(
                &mut stream,
                &mut seen_any_chunk,
                &mut content_deadline,
                &diagnostics,
                target,
                provider,
                model_name.as_str(),
                provider_timeout_policy,
                event_tx,
                observation,
            )
            .await?
            {
                observe_startup_chunk(turn_id, &chunk);
                push_message(&mut message_collector, &chunk)?;
                commentary_ui
                    .push(
                        &chunk,
                        &message_collector,
                        workspace_id,
                        thread_id,
                        turn_id,
                        event_tx,
                    )
                    .await?;
                if let Err(error) = response_limits.validate_stream_chunk(&chunk) {
                    return Err(provider_response_limit_error(
                        target,
                        provider_name.as_str(),
                        model_name.as_str(),
                        ProviderTransportKind::Stream,
                        error,
                    ));
                }
                if let Some(snapshot) = &chunk.usage {
                    usage.get_or_insert_with(Default::default).update(snapshot);
                    observation.observe(snapshot);
                }
                if chunk.provider_replay_state.is_some() {
                    provider_replay_state = chunk.provider_replay_state.take();
                    bind_replay_to_response_target(
                        &mut provider_replay_state,
                        provider_name.as_str(),
                        model_name.as_str(),
                    );
                }

                validate_stream_append_limits(
                    &response_limits,
                    full_text.len(),
                    full_reasoning.len(),
                    chunk.delta.as_str(),
                    chunk.reasoning_delta.as_deref(),
                    target,
                    provider_name.as_str(),
                    model_name.as_str(),
                    ProviderTransportKind::Stream,
                )?;

                if let Some(reasoning_delta) = chunk.reasoning_delta
                    && !reasoning_delta.is_empty()
                {
                    full_reasoning.push_str(reasoning_delta.as_str());
                    super::emit_progress_event(
                        event_tx,
                        AgentProgressEvent::ItemDelta {
                            notification: ItemDeltaNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item_id: thinking_item_id.to_owned(),
                                delta: reasoning_delta,
                                stream: Some(pioneer_protocol::ItemDeltaStream::Generic),
                                payload: Some(
                                    serde_json::json!({"startup_output_kind":"reasoning"}),
                                ),
                                markdown: None,
                                markdown_version: None,
                            },
                        },
                    )
                    .await?;
                }

                full_text.push_str(message_collector.result_delta());

                validate_provider_tool_calls(
                    chunk.tool_calls.as_slice(),
                    target,
                    provider_name.as_str(),
                    model_name.as_str(),
                    ProviderTransportKind::Stream,
                )?;
                for tool_call in chunk.tool_calls {
                    upsert_tool_call(&mut tool_calls, tool_call);
                }
                if let Err(error) = response_limits.validate_accumulated(
                    full_text.as_str(),
                    full_reasoning.as_str(),
                    tool_calls.as_slice(),
                    provider_replay_state.as_ref(),
                ) {
                    return Err(provider_response_limit_error(
                        target,
                        provider_name.as_str(),
                        model_name.as_str(),
                        ProviderTransportKind::Stream,
                        error,
                    ));
                }
                validate_collected_retained(
                    &message_collector,
                    &full_text,
                    &full_reasoning,
                    &tool_calls,
                    provider_replay_state.as_ref(),
                    &commentary_ui.copies,
                )?;
                if chunk.is_final {
                    termination = chunk.termination;
                    break;
                }
            }

            finish_messages(&message_collector)?;
            require_round_termination(
                termination,
                tool_calls.as_slice(),
                target,
                provider_name.as_str(),
                model_name.as_str(),
                ProviderTransportKind::Stream,
            )
        }
        .await;
        let termination = match received
            .map_err(|error| admit_response_protocol_fallback(error, provider.as_ref()))
        {
            Ok(termination) => termination,
            Err(error) => {
                persist_failed_provider_observation(
                    event_tx,
                    thread_id,
                    turn_id,
                    thinking_item_id,
                    &history_text(&full_text, message_collector.messages()),
                    &full_reasoning,
                    &tool_calls,
                    provider_replay_state.as_ref(),
                    &commentary_ui.copies,
                )
                .await?;
                return Err(error);
            }
        };
        lifecycle_metric.finish(pioneer_observability::NativeLifecycleOutcome::Succeeded);
        return Ok(AgentRoundResponse {
            observed_attempt_operation_id: None,
            round_id: super::generate_id(super::TURN_ITEM_ID_LEN),
            messages: message_collector.into_messages(),
            ui_copies: commentary_ui.copies,
            text: full_text,
            reasoning: full_reasoning,
            tool_calls,
            provider_replay_state,
            provider_token_count: total_token_usage(usage.as_ref()),
            usage,
            termination,
        });
    }

    let model_name = request.model.clone();

    let mut response = provider.chat(request).await.map_err(|error| {
        observation.observe_error(&error);
        adapter_error_for_target(
            FailureTarget::new(thinking_item_id, TurnItemType::Reasoning),
            provider.as_ref(),
            model_name.as_str(),
            ProviderTransportKind::NonStream,
            ProviderFailureStage::Connect,
            "provider chat error",
            &error,
        )
    })?;
    if let Some(usage) = &response.usage {
        observation.observe(usage);
    }
    bind_replay_to_response_target(
        &mut response.provider_replay_state,
        provider.name(),
        model_name.as_str(),
    );

    validate_messages(&response)?;
    let mut commentary_ui = CommentaryUi::default();
    commentary_ui
        .response(&response, workspace_id, thread_id, turn_id, event_tx)
        .await?;
    let startup_output = if !response.text.is_empty() {
        Some(pioneer_observability::turn_startup::Output::BufferedText)
    } else if response
        .reasoning_content
        .as_ref()
        .is_some_and(|s| !s.is_empty())
    {
        Some(pioneer_observability::turn_startup::Output::BufferedReasoning)
    } else if !response.tool_calls.is_empty() {
        Some(pioneer_observability::turn_startup::Output::ToolCall)
    } else {
        None
    };
    if let Some(output) = startup_output {
        pioneer_observability::turn_startup::runtime_output(turn_id, output);
    }

    let response_limits = ProviderResponseLimits::default();
    if let Err(error) = response_limits.validate_chat_response(&response) {
        return Err(provider_response_limit_error(
            FailureTarget::new(thinking_item_id, TurnItemType::Reasoning),
            provider.name(),
            model_name.as_str(),
            ProviderTransportKind::NonStream,
            error,
        ));
    }

    let provider_token_count = total_token_usage(response.usage.as_ref());
    let reasoning = response.reasoning_content.unwrap_or_default();

    if !reasoning.is_empty() {
        super::emit_progress_event(
            event_tx,
            AgentProgressEvent::ItemDelta {
                notification: ItemDeltaNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item_id: thinking_item_id.to_owned(),
                    delta: reasoning.clone(),
                    stream: Some(pioneer_protocol::ItemDeltaStream::Generic),
                    payload: Some(serde_json::json!({"startup_output_kind":"buffered_reasoning"})),
                    markdown: None,
                    markdown_version: None,
                },
            },
        )
        .await?;
    }

    let termination = match require_round_termination(
        Some(response.termination.clone()),
        response.tool_calls.as_slice(),
        FailureTarget::new(thinking_item_id, TurnItemType::Reasoning),
        provider.name(),
        &model_name,
        ProviderTransportKind::NonStream,
    ) {
        Ok(termination) => termination,
        Err(error) => {
            persist_failed_provider_observation(
                event_tx,
                thread_id,
                turn_id,
                thinking_item_id,
                &history_text(&response.text, &response.messages),
                &reasoning,
                &response.tool_calls,
                response.provider_replay_state.as_ref(),
                &commentary_ui.copies,
            )
            .await?;
            return Err(error);
        }
    };
    lifecycle_metric.finish(pioneer_observability::NativeLifecycleOutcome::Succeeded);
    Ok(AgentRoundResponse {
        observed_attempt_operation_id: None,
        round_id: super::generate_id(super::TURN_ITEM_ID_LEN),
        messages: response.messages,
        ui_copies: commentary_ui.copies,
        text: response.text,
        reasoning,
        tool_calls: response.tool_calls,
        provider_replay_state: response.provider_replay_state,
        provider_token_count,
        usage: response.usage,
        termination,
    })
}

async fn stream_provider_response_observed(
    provider: &Arc<dyn Provider>,
    request: ChatRequest,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    thinking_item_id: &str,
    message_item_id: &str,
    provider_timeout_policy: ProviderTimeoutPolicy,
    event_tx: &AgentEventHub,
    observation: &ProviderAttemptObservation,
) -> Result<(String, Option<pioneer_provider::TokenUsage>), ChatTurnError> {
    let provider_timeout_policy =
        provider_timeout_policy.for_service_mode(request.service_mode.as_ref());
    observe_startup_request(turn_id, provider.as_ref());
    let mut lifecycle_metric = NativeProviderRoundMetric::start();
    let provider_name = provider.name().to_owned();
    let model_name = request.model.clone();

    let connect_target = FailureTarget::new(thinking_item_id, TurnItemType::Reasoning);
    let pioneer_provider::ProviderStream {
        mut stream,
        diagnostics,
        message_delivery,
    } = {
        let _startup_part = pioneer_observability::turn_startup::stage(
            turn_id,
            pioneer_observability::turn_startup::Stage::ProviderConnect,
        );
        provider
            .stream_chat_with_diagnostics(request)
            .await
            .map_err(|error| {
                observation.observe_error(&error);
                adapter_error_for_target(
                    connect_target,
                    provider.as_ref(),
                    model_name.as_str(),
                    ProviderTransportKind::Stream,
                    ProviderFailureStage::Connect,
                    "provider stream error",
                    &error,
                )
            })?
    };

    let mut full_text = String::new();
    let mut message_collector = ProviderMessageCollector::default();
    let mut commentary_ui = CommentaryUi {
        previews: message_delivery == pioneer_provider::ProviderMessageDelivery::Provisional,
        ..Default::default()
    };
    let mut reasoning_parts = String::new();
    let mut message_started = false;
    let mut completed_reasoning_len = None;
    let mut stream_tool_calls = Vec::new();
    let mut termination = None;
    let mut usage: Option<pioneer_provider::TokenUsage> = None;
    let mut seen_any_chunk = false;
    let mut content_deadline = None;
    let response_limits = ProviderResponseLimits::default();

    let mut provider_replay_state = None;
    let received: Result<(), ChatTurnError> = async {
        while let Some(chunk) = read_next_stream_chunk(
            &mut stream,
            &mut seen_any_chunk,
            &mut content_deadline,
            &diagnostics,
            response_stream_target(message_started, thinking_item_id, message_item_id),
            provider,
            model_name.as_str(),
            provider_timeout_policy,
            event_tx,
            observation,
        )
        .await?
        {
            observe_startup_chunk(turn_id, &chunk);
            if let Err(error) = response_limits.validate_stream_chunk(&chunk) {
                return Err(provider_response_limit_error(
                    response_stream_target(message_started, thinking_item_id, message_item_id),
                    provider_name.as_str(),
                    model_name.as_str(),
                    ProviderTransportKind::Stream,
                    error,
                ));
            }
            push_message(&mut message_collector, &chunk)?;
            commentary_ui
                .push(
                    &chunk,
                    &message_collector,
                    workspace_id,
                    thread_id,
                    turn_id,
                    event_tx,
                )
                .await?;
            let result_delta = message_collector.result_delta().to_owned();
            let StreamChunk {
                message: _,
                usage: chunk_usage,
                delta: _,
                reasoning_delta,
                tool_calls,
                is_final,
                provider_replay_state: chunk_replay,
                termination: chunk_termination,
            } = chunk;

            if let Some(snapshot) = &chunk_usage {
                usage.get_or_insert_with(Default::default).update(snapshot);
                observation.observe(snapshot);
            }
            if chunk_replay.is_some() {
                provider_replay_state = chunk_replay;
                bind_replay_to_response_target(
                    &mut provider_replay_state,
                    provider_name.as_str(),
                    model_name.as_str(),
                );
            }

            let delta = result_delta;
            let target = response_stream_target(message_started, thinking_item_id, message_item_id);
            validate_stream_append_limits(
                &response_limits,
                full_text.len(),
                reasoning_parts.len(),
                delta.as_str(),
                reasoning_delta.as_deref(),
                target,
                provider_name.as_str(),
                model_name.as_str(),
                ProviderTransportKind::Stream,
            )?;

            validate_provider_tool_calls(
                tool_calls.as_slice(),
                target,
                provider_name.as_str(),
                model_name.as_str(),
                ProviderTransportKind::Stream,
            )?;
            for tool_call in tool_calls {
                upsert_tool_call(&mut stream_tool_calls, tool_call);
            }

            if let Some(reasoning) = reasoning_delta
                && !reasoning.is_empty()
            {
                reasoning_parts.push_str(reasoning.as_str());

                super::emit_progress_event(
                    event_tx,
                    AgentProgressEvent::ItemDelta {
                        notification: ItemDeltaNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item_id: thinking_item_id.to_owned(),
                            delta: reasoning,
                            stream: Some(pioneer_protocol::ItemDeltaStream::Generic),
                            payload: Some(serde_json::json!({"startup_output_kind":"reasoning"})),
                            markdown: None,
                            markdown_version: None,
                        },
                    },
                )
                .await?;
            }

            if !delta.is_empty() {
                full_text.push_str(delta.as_str());
            }
            if !commentary_ui.previews && !delta.is_empty() {
                if !message_started {
                    message_started = true;
                    let reasoning_text = reasoning_parts.clone();

                    super::emit_durable_event(
                        event_tx,
                        AgentDurableEvent::ItemCompleted {
                            notification: ItemCompletedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::Reasoning {
                                    id: thinking_item_id.to_owned(),
                                    summary: Vec::new(),
                                    content: if reasoning_text.is_empty() {
                                        Vec::new()
                                    } else {
                                        vec![reasoning_text]
                                    },
                                },
                            },
                        },
                    )
                    .await?;
                    completed_reasoning_len = Some(reasoning_parts.len());

                    super::emit_durable_event(
                        event_tx,
                        AgentDurableEvent::ItemStarted {
                            notification: ItemStartedNotification {
                                workspace_id: workspace_id.to_owned(),
                                thread_id: thread_id.to_owned(),
                                turn_id: turn_id.to_owned(),
                                item: TurnItem::AgentMessage {
                                    id: message_item_id.to_owned(),
                                    text: String::new(),
                                    phase: Default::default(),
                                    markdown: None,
                                    markdown_version: None,
                                },
                            },
                        },
                    )
                    .await?;
                }

                super::emit_progress_event(
                    event_tx,
                    AgentProgressEvent::ItemDelta {
                        notification: ItemDeltaNotification {
                            workspace_id: workspace_id.to_owned(),
                            thread_id: thread_id.to_owned(),
                            turn_id: turn_id.to_owned(),
                            item_id: message_item_id.to_owned(),
                            delta,
                            stream: Some(pioneer_protocol::ItemDeltaStream::AgentMessage),
                            payload: None,
                            markdown: None,
                            markdown_version: None,
                        },
                    },
                )
                .await?;
            }

            if let Err(error) = response_limits.validate_accumulated(
                full_text.as_str(),
                reasoning_parts.as_str(),
                stream_tool_calls.as_slice(),
                None,
            ) {
                return Err(provider_response_limit_error(
                    response_stream_target(message_started, thinking_item_id, message_item_id),
                    provider_name.as_str(),
                    model_name.as_str(),
                    ProviderTransportKind::Stream,
                    error,
                ));
            }
            validate_collected_retained(
                &message_collector,
                &full_text,
                &reasoning_parts,
                &stream_tool_calls,
                provider_replay_state.as_ref(),
                &commentary_ui.copies,
            )?;
            if is_final {
                termination = chunk_termination;
                break;
            }
        }

        finish_messages(&message_collector)?;
        require_round_termination(
            termination,
            stream_tool_calls.as_slice(),
            response_stream_target(message_started, thinking_item_id, message_item_id),
            provider_name.as_str(),
            model_name.as_str(),
            ProviderTransportKind::Stream,
        )?;
        Ok(())
    }
    .await;
    if let Err(error) =
        received.map_err(|error| admit_response_protocol_fallback(error, provider.as_ref()))
    {
        persist_failed_provider_observation(
            event_tx,
            thread_id,
            turn_id,
            thinking_item_id,
            &history_text(&full_text, message_collector.messages()),
            &reasoning_parts,
            &stream_tool_calls,
            provider_replay_state.as_ref(),
            &commentary_ui.copies,
        )
        .await?;
        return Err(error);
    }
    if completed_reasoning_len != Some(reasoning_parts.len()) {
        super::send_reasoning_completed(
            workspace_id,
            thread_id,
            turn_id,
            thinking_item_id,
            &reasoning_parts,
            event_tx,
        )
        .await?;
    }
    if !message_started && !full_text.trim().is_empty() {
        // Replace runtime previews only after successful request termination.
        // The canonical final still follows history ACK and finalization gates.
        super::emit_durable_event(
            event_tx,
            AgentDurableEvent::ItemStarted {
                notification: ItemStartedNotification {
                    workspace_id: workspace_id.into(),
                    thread_id: thread_id.into(),
                    turn_id: turn_id.into(),
                    item: TurnItem::AgentMessage {
                        id: message_item_id.into(),
                        text: String::new(),
                        phase: Default::default(),
                        markdown: None,
                        markdown_version: None,
                    },
                },
            },
        )
        .await?;
    }
    let mut copies = commentary_ui.copies;
    copies.extend(reasoning_copy(thinking_item_id, &reasoning_parts));
    if !full_text.trim().is_empty() {
        copies.push(final_copy(message_item_id, &full_text));
    }
    let envelope = completed_envelope(
        super::generate_id(super::TURN_ITEM_ID_LEN),
        history_text(&full_text, message_collector.messages()),
        &reasoning_parts,
        provider_replay_state.as_ref(),
        copies,
    );
    if stream_tool_calls.is_empty() {
        persist_completed_response(event_tx, thread_id, turn_id, &envelope).await?;
    }
    if full_text.trim().is_empty() {
        return Err(ChatTurnError::Terminal(
            "provider completed without a final message".into(),
        ));
    }
    for tool_call in stream_tool_calls {
        super::emit_durable_event(
            event_tx,
            AgentDurableEvent::ItemStarted {
                notification: ItemStartedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: super::tooling::build_started_tool_turn_item(
                        tool_call.id.clone(),
                        tool_call.name.clone(),
                        tool_call.arguments.clone(),
                        None,
                        pioneer_protocol::TurnItemExecutionClass::Standard,
                        None,
                        None,
                    ),
                },
            },
        )
        .await?;

        super::emit_durable_event(
            event_tx,
            AgentDurableEvent::ItemCompleted {
                notification: ItemCompletedNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item: super::tooling::build_completed_tool_turn_item(
                        tool_call.id,
                        tool_call.name,
                        tool_call.arguments,
                        None,
                        pioneer_protocol::TurnItemExecutionClass::Standard,
                        None,
                        None,
                    ),
                },
            },
        )
        .await?;
    }

    let assistant_text = full_text;

    super::emit_durable_event(
        event_tx,
        AgentDurableEvent::TurnFinalizationPrepared {
            notification: ItemCompletedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                item: TurnItem::AgentMessage {
                    id: message_item_id.to_owned(),
                    text: assistant_text.clone(),
                    phase: Default::default(),
                    markdown: None,
                    markdown_version: None,
                },
            },
            generation: super::TURN_FINALIZATION_GENERATION,
            task_finalization_revision: None,
        },
    )
    .await?;

    lifecycle_metric.finish(pioneer_observability::NativeLifecycleOutcome::Succeeded);
    Ok((assistant_text, usage))
}

async fn non_stream_provider_response_observed(
    provider: &Arc<dyn Provider>,
    request: ChatRequest,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    thinking_item_id: &str,
    message_item_id: &str,
    event_tx: &AgentEventHub,
    observation: &ProviderAttemptObservation,
) -> Result<(String, Option<pioneer_provider::TokenUsage>), ChatTurnError> {
    observe_startup_request(turn_id, provider.as_ref());
    let mut lifecycle_metric = NativeProviderRoundMetric::start();
    let model_name = request.model.clone();

    let mut response = provider.chat(request).await.map_err(|error| {
        observation.observe_error(&error);
        adapter_error_for_target(
            FailureTarget::new(thinking_item_id, TurnItemType::Reasoning),
            provider.as_ref(),
            model_name.as_str(),
            ProviderTransportKind::NonStream,
            ProviderFailureStage::Connect,
            "provider error",
            &error,
        )
    })?;

    if let Some(usage) = &response.usage {
        observation.observe(usage);
    }
    bind_replay_to_response_target(
        &mut response.provider_replay_state,
        provider.name(),
        &model_name,
    );
    if !response.text.is_empty() {
        pioneer_observability::turn_startup::runtime_output(
            turn_id,
            pioneer_observability::turn_startup::Output::BufferedText,
        );
    } else if response
        .reasoning_content
        .as_ref()
        .is_some_and(|s| !s.is_empty())
    {
        pioneer_observability::turn_startup::runtime_output(
            turn_id,
            pioneer_observability::turn_startup::Output::BufferedReasoning,
        );
    }
    let response_limits = ProviderResponseLimits::default();
    if let Err(error) = response_limits.validate_chat_response(&response) {
        return Err(provider_response_limit_error(
            FailureTarget::new(thinking_item_id, TurnItemType::Reasoning),
            provider.name(),
            model_name.as_str(),
            ProviderTransportKind::NonStream,
            error,
        ));
    }

    validate_messages(&response)?;
    let mut commentary_ui = CommentaryUi::default();
    commentary_ui
        .response(&response, workspace_id, thread_id, turn_id, event_tx)
        .await?;
    if let Err(error) = require_round_termination(
        Some(response.termination.clone()),
        response.tool_calls.as_slice(),
        FailureTarget::new(thinking_item_id, TurnItemType::Reasoning),
        provider.name(),
        &model_name,
        ProviderTransportKind::NonStream,
    ) {
        persist_failed_provider_observation(
            event_tx,
            thread_id,
            turn_id,
            thinking_item_id,
            &history_text(&response.text, &response.messages),
            response.reasoning_content.as_deref().unwrap_or_default(),
            &response.tool_calls,
            response.provider_replay_state.as_ref(),
            &commentary_ui.copies,
        )
        .await?;
        return Err(error);
    }
    let reasoning = response.reasoning_content.as_deref().unwrap_or_default();
    super::send_reasoning_completed(
        workspace_id,
        thread_id,
        turn_id,
        thinking_item_id,
        reasoning,
        event_tx,
    )
    .await?;
    let mut copies = commentary_ui.copies;
    copies.extend(reasoning_copy(thinking_item_id, reasoning));
    if !response.text.trim().is_empty() {
        copies.push(final_copy(message_item_id, &response.text));
    }
    let envelope = completed_envelope(
        super::generate_id(super::TURN_ITEM_ID_LEN),
        history_text(&response.text, &response.messages),
        reasoning,
        response.provider_replay_state.as_ref(),
        copies,
    );
    if response.tool_calls.is_empty() {
        persist_completed_response(event_tx, thread_id, turn_id, &envelope).await?;
    }
    if response.text.trim().is_empty() {
        return Err(ChatTurnError::Terminal(
            "provider completed without a final message".into(),
        ));
    }
    super::emit_durable_event(
        event_tx,
        AgentDurableEvent::ItemStarted {
            notification: ItemStartedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                item: TurnItem::AgentMessage {
                    id: message_item_id.to_owned(),
                    text: String::new(),
                    phase: Default::default(),
                    markdown: None,
                    markdown_version: None,
                },
            },
        },
    )
    .await?;

    let assistant_text = response.text;

    if !assistant_text.is_empty() {
        super::emit_progress_event(
            event_tx,
            AgentProgressEvent::ItemDelta {
                notification: ItemDeltaNotification {
                    workspace_id: workspace_id.to_owned(),
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                    item_id: message_item_id.to_owned(),
                    delta: assistant_text.clone(),
                    stream: Some(pioneer_protocol::ItemDeltaStream::AgentMessage),
                    payload: Some(serde_json::json!({"startup_output_kind":"buffered_text"})),
                    markdown: None,
                    markdown_version: None,
                },
            },
        )
        .await?;
    }

    super::emit_durable_event(
        event_tx,
        AgentDurableEvent::TurnFinalizationPrepared {
            notification: ItemCompletedNotification {
                workspace_id: workspace_id.to_owned(),
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
                item: TurnItem::AgentMessage {
                    id: message_item_id.to_owned(),
                    text: assistant_text.clone(),
                    phase: Default::default(),
                    markdown: None,
                    markdown_version: None,
                },
            },
            generation: super::TURN_FINALIZATION_GENERATION,
            task_finalization_revision: None,
        },
    )
    .await?;

    lifecycle_metric.finish(pioneer_observability::NativeLifecycleOutcome::Succeeded);
    Ok((assistant_text, response.usage))
}

fn response_stream_target<'a>(
    message_started: bool,
    thinking_item_id: &'a str,
    message_item_id: &'a str,
) -> FailureTarget<'a> {
    if message_started {
        FailureTarget::new(message_item_id, TurnItemType::AgentMessage)
    } else {
        FailureTarget::new(thinking_item_id, TurnItemType::Reasoning)
    }
}

pub(super) fn model_preparation_error(
    item_id: &str,
    provider: &dyn Provider,
    model: &str,
    error: &anyhow::Error,
) -> ChatTurnError {
    adapter_error_for_target(
        FailureTarget::new(item_id, TurnItemType::Reasoning),
        provider,
        model,
        ProviderTransportKind::NonStream,
        ProviderFailureStage::Connect,
        "model capability discovery failed",
        error,
    )
}

fn adapter_error_for_target(
    target: FailureTarget<'_>,
    provider: &dyn Provider,
    model: &str,
    transport: ProviderTransportKind,
    stage: ProviderFailureStage,
    prefix: &str,
    error: &anyhow::Error,
) -> ChatTurnError {
    // Adapter facts can include request/retry metadata even for bounded-body
    // failures. Use the size-only fallback only when no typed facts exist.
    let mut classification = provider.classify_failure(error).or_else(|| {
        if let Some(http_error) =
            error.downcast_ref::<pioneer_provider::ProviderHttpErrorBodyTooLarge>()
        {
            Some(classify_http_error_body_too_large(http_error.status))
        } else if error.downcast_ref::<ProviderResponseTooLarge>().is_some() {
            Some(ProviderFailureClassification::new(
                ProviderFailureClass::ProviderRejected,
            ))
        } else {
            None
        }
    });
    if let Some(id) = pioneer_provider::usage::error_usage(error)
        .and_then(|usage| usage.request_id.clone())
        .and_then(|id| pioneer_protocol::ProviderRequestId::try_from(id).ok())
    {
        classification
            .get_or_insert_with(|| {
                ProviderFailureClassification::new(ProviderFailureClass::Unknown)
            })
            .request_id = Some(id);
    }
    // Usage context has a safe fixed Display. Classify the original cause
    // privately, then persist only the safe outer diagnostic and typed hints.
    let inferred = infer_failure_classification(
        &format!(
            "{prefix}: {}",
            pioneer_provider::usage::classification_source(error)
        ),
        stage,
    );
    let error = provider_failure_error_with_classification(
        target.item_id,
        target.item_type,
        provider.name(),
        model,
        transport,
        stage,
        format!("{prefix}: {error}"),
        Some(merge_failure_classification(classification, inferred)),
    );
    admit_response_protocol_fallback(error, provider)
}

fn admit_response_protocol_fallback(
    mut error: ChatTurnError,
    provider: &dyn Provider,
) -> ChatTurnError {
    if let ChatTurnError::ProviderFailure { failure, .. } = &mut error
        && failure.class == ProviderFailureClass::ResponseProtocol
    {
        failure.is_recoverable_hint = failure.transport == ProviderTransportKind::Stream
            && matches!(
                failure.stage,
                ProviderFailureStage::MidStream | ProviderFailureStage::Finalize
            )
            && provider.supports_non_stream_recovery();
    }
    error
}

fn provider_response_limit_error(
    target: FailureTarget<'_>,
    provider: &str,
    model: &str,
    transport: ProviderTransportKind,
    error: ProviderResponseTooLarge,
) -> ChatTurnError {
    provider_failure_error_with_classification(
        target.item_id,
        target.item_type,
        provider,
        model,
        transport,
        ProviderFailureStage::Finalize,
        error.to_string(),
        Some(ProviderFailureClassification::new(
            ProviderFailureClass::ProviderRejected,
        )),
    )
}

fn validate_stream_append_limits(
    limits: &ProviderResponseLimits,
    text_bytes: usize,
    reasoning_bytes: usize,
    text_delta: &str,
    reasoning_delta: Option<&str>,
    target: FailureTarget<'_>,
    provider: &str,
    model: &str,
    transport: ProviderTransportKind,
) -> Result<(), ChatTurnError> {
    if let Err(error) =
        limits.validate_text_bytes(text_bytes.saturating_add(text_delta.len()), "response_text")
    {
        return Err(provider_response_limit_error(
            target, provider, model, transport, error,
        ));
    }
    if let Some(reasoning_delta) = reasoning_delta
        && let Err(error) =
            limits.validate_reasoning_bytes(reasoning_bytes.saturating_add(reasoning_delta.len()))
    {
        return Err(provider_response_limit_error(
            target, provider, model, transport, error,
        ));
    }
    Ok(())
}

fn require_round_termination(
    termination: Option<ProviderTermination>,
    tool_calls: &[ProviderToolCall],
    target: FailureTarget<'_>,
    provider: &str,
    model: &str,
    transport: ProviderTransportKind,
) -> Result<ProviderTermination, ChatTurnError> {
    let termination = termination.ok_or_else(|| {
        let (class, message) = if transport == ProviderTransportKind::Stream {
            (
                ProviderFailureClass::StreamTruncated,
                "provider stream ended without a terminal marker",
            )
        } else {
            (
                ProviderFailureClass::ResponseProtocol,
                "provider response is missing its terminal state",
            )
        };
        provider_failure_error_with_classification(
            target.item_id,
            target.item_type,
            provider,
            model,
            transport,
            ProviderFailureStage::Finalize,
            message.to_owned(),
            Some(ProviderFailureClassification::new(class)),
        )
    })?;

    validate_provider_tool_calls(tool_calls, target, provider, model, transport)?;

    let failure = match &termination {
        ProviderTermination::Complete if !tool_calls.is_empty() => Some((
            ProviderFailureClass::ResponseProtocol,
            "provider declared a complete text response while returning tool calls".to_owned(),
        )),
        ProviderTermination::ToolCalls if tool_calls.is_empty() => Some((
            ProviderFailureClass::ResponseProtocol,
            "provider declared tool calls but returned no complete tool call".to_owned(),
        )),
        ProviderTermination::Complete | ProviderTermination::ToolCalls => None,
        ProviderTermination::Length => Some((
            ProviderFailureClass::MaxOutputTokens,
            "provider stopped because the output token limit was reached".to_owned(),
        )),
        ProviderTermination::ContentFiltered | ProviderTermination::Safety => Some((
            ProviderFailureClass::ProviderRejected,
            "provider stopped the response because of a content or safety policy".to_owned(),
        )),
        ProviderTermination::Cancelled => Some((
            ProviderFailureClass::ProviderRejected,
            "provider cancelled the response before completion".to_owned(),
        )),
        ProviderTermination::ProviderError => Some((
            ProviderFailureClass::Provider5xx,
            "provider terminated the response with an error".to_owned(),
        )),
        ProviderTermination::Unknown(_) => Some((
            ProviderFailureClass::ResponseProtocol,
            "provider returned an unknown terminal reason".to_owned(),
        )),
    };

    if let Some((class, message)) = failure {
        return Err(provider_failure_error_with_classification(
            target.item_id,
            target.item_type,
            provider,
            model,
            transport,
            ProviderFailureStage::Finalize,
            message,
            Some(ProviderFailureClassification::new(class)),
        ));
    }

    Ok(termination)
}

fn validate_provider_tool_calls(
    tool_calls: &[ProviderToolCall],
    target: FailureTarget<'_>,
    provider: &str,
    model: &str,
    transport: ProviderTransportKind,
) -> Result<(), ChatTurnError> {
    let mut provider_call_ids = std::collections::HashSet::with_capacity(tool_calls.len());
    for call in tool_calls {
        let malformed = call.id.trim().is_empty()
            || call.name.trim().is_empty()
            || serde_json::from_str::<serde_json::Value>(call.arguments.as_str()).is_err()
            || !provider_call_ids.insert(call.id.as_str());
        if malformed {
            return Err(provider_failure_error_with_classification(
                target.item_id,
                target.item_type,
                provider,
                model,
                transport,
                ProviderFailureStage::Finalize,
                "provider returned an incomplete or duplicate tool-call identity".to_owned(),
                Some(ProviderFailureClassification::new(
                    ProviderFailureClass::ResponseProtocol,
                )),
            ));
        }
    }
    Ok(())
}

fn upsert_tool_call(tool_calls: &mut Vec<ProviderToolCall>, incoming: ProviderToolCall) {
    if incoming.id.is_empty() {
        if !tool_calls.iter().any(|existing| {
            existing.name == incoming.name && existing.arguments == incoming.arguments
        }) {
            tool_calls.push(incoming);
        }
        return;
    }

    if let Some(existing) = tool_calls
        .iter_mut()
        .find(|existing| existing.id == incoming.id)
    {
        merge_tool_call(existing, incoming);
        return;
    }

    tool_calls.push(incoming);
}

fn merge_tool_call(existing: &mut ProviderToolCall, incoming: ProviderToolCall) {
    if should_replace_tool_name(existing.name.as_str(), incoming.name.as_str()) {
        existing.name = incoming.name;
    }
    if should_replace_tool_arguments(existing.arguments.as_str(), incoming.arguments.as_str()) {
        existing.arguments = incoming.arguments;
    }
}

fn should_replace_tool_name(current: &str, next: &str) -> bool {
    if next.is_empty() {
        return false;
    }
    if current.is_empty() {
        return true;
    }
    if next == current {
        return false;
    }
    next.len() > current.len()
}

fn should_replace_tool_arguments(current: &str, next: &str) -> bool {
    if next.trim().is_empty() || next.trim() == "{}" {
        return false;
    }
    if current.trim().is_empty() || current.trim() == "{}" {
        return true;
    }
    if next == current {
        return false;
    }
    next.len() >= current.len()
}

async fn read_next_stream_chunk<S>(
    stream: &mut S,
    seen_any_chunk: &mut bool,
    content_deadline: &mut Option<tokio::time::Instant>,
    diagnostics: &pioneer_provider::ProviderStreamDiagnostics,
    target: FailureTarget<'_>,
    provider: &Arc<dyn Provider>,
    model_name: &str,
    provider_timeout_policy: ProviderTimeoutPolicy,
    event_tx: &AgentEventHub,
    observation: &ProviderAttemptObservation,
) -> Result<Option<StreamChunk>, ChatTurnError>
where
    S: Stream<Item = anyhow::Result<StreamChunk>> + Unpin,
{
    let stage = if *seen_any_chunk {
        ProviderFailureStage::MidStream
    } else {
        ProviderFailureStage::FirstChunk
    };

    let wait = if *seen_any_chunk {
        provider_timeout_policy.inter_chunk_idle_timeout
    } else {
        provider_timeout_policy.first_chunk_timeout
    };

    let deadline = *content_deadline.get_or_insert_with(|| tokio::time::Instant::now() + wait);
    let next_chunk = tokio::time::timeout_at(deadline, async {
        loop {
            let next = stream.next().await;
            if let Some(Ok(chunk)) = &next {
                observation.capture_chunk_boundary(Some(chunk));
                let identity_only = !chunk.is_final
                    && chunk.message.is_none()
                    && chunk.delta.is_empty()
                    && chunk.reasoning_delta.is_none()
                    && chunk.tool_calls.is_empty()
                    && chunk.provider_replay_state.is_none()
                    && chunk.termination.is_none()
                    && chunk.usage.as_ref().is_some_and(|usage| {
                        usage.input_tokens.is_none()
                            && usage.output_tokens.is_none()
                            && usage.uncached_input_tokens.is_none()
                            && usage.cache_read_input_tokens.is_none()
                            && usage.cache_write_input_tokens.is_none()
                            && usage.reasoning_tokens.is_none()
                            && usage.reported_total_tokens.is_none()
                    });
                if identity_only {
                    // Correlation evidence must survive without resetting the
                    // request's first/inter-chunk deadline or counting as progress.
                    observation.observe(chunk.usage.as_ref().expect("identity usage"));
                    continue;
                }
            }
            if next.is_none() {
                observation.capture_chunk_boundary(None);
            }
            break next;
        }
    })
    .await
    .map_err(|_| {
        let mut classification =
            ProviderFailureClassification::new(ProviderFailureClass::StreamStall);
        classification.request_id = diagnostics.request_id();
        provider_failure_error_with_classification(
            target.item_id,
            target.item_type,
            provider.name(),
            model_name,
            ProviderTransportKind::Stream,
            stage,
            "stream stall: chunk timeout exceeded".to_owned(),
            Some(classification),
        )
    });
    // Recording waits are outside the provider's stream-stall timer. A failed
    // commit is terminal observation failure, never a retryable network stall.
    observation.flush_milestones(event_tx).await?;
    let next_chunk = next_chunk?;
    let Some(chunk_result) = next_chunk else {
        return Ok(None);
    };

    let chunk = chunk_result.map_err(|error| {
        observation.observe_error(&error);
        adapter_error_for_target(
            target,
            provider.as_ref(),
            model_name,
            ProviderTransportKind::Stream,
            ProviderFailureStage::MidStream,
            "stream chunk error",
            &error,
        )
    })?;

    if !chunk.delta.is_empty()
        || chunk
            .reasoning_delta
            .as_ref()
            .is_some_and(|s| !s.is_empty())
        || !chunk.tool_calls.is_empty()
    {
        *seen_any_chunk = true;
        *content_deadline =
            Some(tokio::time::Instant::now() + provider_timeout_policy.inter_chunk_idle_timeout);
    }
    Ok(Some(chunk))
}

#[cfg(test)]
pub(super) fn provider_failure_error(
    item_id: &str,
    item_type: TurnItemType,
    provider: &str,
    model: &str,
    transport: ProviderTransportKind,
    stage: ProviderFailureStage,
    error_message: String,
) -> ChatTurnError {
    provider_failure_error_with_classification(
        item_id,
        item_type,
        provider,
        model,
        transport,
        stage,
        error_message,
        None,
    )
}

fn provider_failure_error_with_classification(
    item_id: &str,
    item_type: TurnItemType,
    provider: &str,
    model: &str,
    transport: ProviderTransportKind,
    stage: ProviderFailureStage,
    error_message: String,
    classification: Option<ProviderFailureClassification>,
) -> ChatTurnError {
    let classification = merge_failure_classification(
        classification,
        infer_failure_classification(&error_message, stage),
    );
    let ProviderFailureClassification {
        is_network_error: _,
        raw_response,
        error_reason,
        request_id,
        class,
        http_status,
        provider_code,
        retry_after_ms,
    } = classification;
    let is_recoverable_hint = provider_failure_class_is_recoverable(class);

    ChatTurnError::ProviderFailure {
        item_id: item_id.to_owned(),
        item_type,
        failure: ProviderFailureDetails {
            raw_response,
            error_reason,
            request_id,
            provider: provider.to_owned(),
            model: model.to_owned(),
            transport,
            class,
            stage,
            http_status,
            provider_code,
            retry_after_ms,
            is_recoverable_hint,
            message: Some(error_message),
        },
    }
}

fn infer_failure_classification(
    message: &str,
    stage: ProviderFailureStage,
) -> ProviderFailureClassification {
    ProviderFailureClassification {
        is_network_error: false,
        raw_response: None,
        error_reason: None,
        request_id: None,
        class: classify_provider_failure_message(message, stage),
        // Message text can classify legacy failures, but cannot prove that an
        // HTTP response was received (or establish its numeric status).
        http_status: None,
        provider_code: extract_provider_code(message),
        retry_after_ms: extract_retry_after_ms(&message.to_ascii_lowercase()),
    }
}

fn merge_failure_classification(
    classification: Option<ProviderFailureClassification>,
    mut inferred: ProviderFailureClassification,
) -> ProviderFailureClassification {
    // Display text can retain legacy transient hints, but must never authorize
    // history reduction. Both adapter translation and final failure creation
    // merge here, so a second fallback cannot restore an unconfirmed overflow.
    if matches!(
        inferred.class,
        ProviderFailureClass::PromptTooLong | ProviderFailureClass::ContextTooLarge
    ) {
        inferred.class = ProviderFailureClass::Unknown;
    }
    match classification {
        Some(mut classification) => {
            if matches!(
                classification.class,
                ProviderFailureClass::PromptTooLong | ProviderFailureClass::ContextTooLarge
            ) {
                // A few adapters classify a typed HTTP rejection's body using
                // legacy text rules. Auth/transient HTTP evidence vetoes that
                // body's misleading size claim; other typed classes stay authoritative.
                classification.class = match classification.http_status {
                    Some(401) => ProviderFailureClass::AuthExpired,
                    Some(403) => ProviderFailureClass::AuthOrPermission,
                    Some(408 | 425) => ProviderFailureClass::NetworkTransient,
                    Some(429) => ProviderFailureClass::RateLimit,
                    Some(500..=599) => ProviderFailureClass::Provider5xx,
                    _ => classification.class,
                };
            }
            ProviderFailureClassification {
                is_network_error: classification.is_network_error,
                raw_response: classification.raw_response,
                error_reason: classification.error_reason,
                request_id: classification.request_id,
                class: classification.class,
                // Do not promote a Display-only number to HTTP authority for
                // the second merge of a confirmed overflow classification.
                http_status: if matches!(
                    classification.class,
                    ProviderFailureClass::PromptTooLong | ProviderFailureClass::ContextTooLarge
                ) {
                    classification.http_status
                } else {
                    classification.http_status.or(inferred.http_status)
                },
                provider_code: classification.provider_code.or(inferred.provider_code),
                retry_after_ms: classification.retry_after_ms.or(inferred.retry_after_ms),
            }
        }
        None => inferred,
    }
}

fn provider_failure_class_is_recoverable(class: ProviderFailureClass) -> bool {
    matches!(
        class,
        ProviderFailureClass::NetworkTransient
            | ProviderFailureClass::RateLimit
            | ProviderFailureClass::Provider5xx
            | ProviderFailureClass::AuthExpired
            | ProviderFailureClass::AuthOrPermission
            | ProviderFailureClass::ModelNotFound
            | ProviderFailureClass::PromptTooLong
            | ProviderFailureClass::ContextTooLarge
            | ProviderFailureClass::MaxOutputTokens
            | ProviderFailureClass::StreamStall
            | ProviderFailureClass::StreamTruncated
            | ProviderFailureClass::EmptyResponse
            | ProviderFailureClass::UnsupportedImageInput
            | ProviderFailureClass::UnsupportedToolCalling
            | ProviderFailureClass::UnsupportedStreaming
            | ProviderFailureClass::PermissionDenied
    )
}

pub(crate) fn classify_provider_failure_message(
    error_message: &str,
    stage: ProviderFailureStage,
) -> ProviderFailureClass {
    let lower = error_message.to_ascii_lowercase();
    let http_status = extract_http_status(error_message);
    let provider_code = extract_provider_code(error_message);
    classify_provider_failure_class(lower.as_str(), stage, http_status, provider_code.as_deref())
}

fn extract_http_status(message: &str) -> Option<u16> {
    let bytes = message.as_bytes();
    for window in bytes.windows(3) {
        if window.iter().all(|b| b.is_ascii_digit()) {
            let value = std::str::from_utf8(window).ok()?.parse::<u16>().ok()?;
            if (100..600).contains(&value) {
                return Some(value);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registry_usage_metadata_is_transparent_to_production_failure_translation() {
        struct Failing {
            message: &'static str,
            classification: Option<ProviderFailureClassification>,
        }
        #[async_trait::async_trait]
        impl Provider for Failing {
            fn name(&self) -> &str {
                "openrouter"
            }
            fn classify_failure(&self, _: &anyhow::Error) -> Option<ProviderFailureClassification> {
                self.classification.clone()
            }
            async fn chat(&self, _: ChatRequest) -> anyhow::Result<pioneer_provider::ChatResponse> {
                Err(anyhow::anyhow!(self.message))
            }
            async fn stream_chat(
                &self,
                _: ChatRequest,
            ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
            {
                let snapshot = TokenUsage {
                    generation_id: Some("gen-header".into()),
                    input_tokens: None,
                    output_tokens: Some(0),
                    cache_read_input_tokens: Some(8),
                    ..Default::default()
                };
                Ok(Box::pin(futures_util::stream::iter(vec![
                    Ok(StreamChunk::usage(snapshot.clone())),
                    Ok(StreamChunk::usage(snapshot)),
                    Err(anyhow::anyhow!(self.message)),
                ])))
            }
        }
        let request = || ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "fixture".into(),
            messages: vec![],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        for (message, stage, class, typed) in [
            (
                "OpenRouter API error 429: {\"code\":\"rate_limit_exceeded\"} retry-after: 2",
                ProviderFailureStage::Connect,
                ProviderFailureClass::RateLimit,
                false,
            ),
            (
                "OpenRouter API error 503: unavailable",
                ProviderFailureStage::Connect,
                ProviderFailureClass::Provider5xx,
                false,
            ),
            (
                "connection reset by peer",
                ProviderFailureStage::MidStream,
                ProviderFailureClass::NetworkTransient,
                false,
            ),
            (
                "provider API error 400: invalid request",
                ProviderFailureStage::MidStream,
                ProviderFailureClass::ProviderRejected,
                false,
            ),
            (
                "provider returned empty response",
                ProviderFailureStage::Finalize,
                ProviderFailureClass::EmptyResponse,
                true,
            ),
            (
                "opaque adapter failure",
                ProviderFailureStage::FirstChunk,
                ProviderFailureClass::RateLimit,
                true,
            ),
        ] {
            let inner = Arc::new(Failing {
                message,
                classification: typed.then(|| ProviderFailureClassification {
                    is_network_error: false,
                    raw_response: None,
                    error_reason: None,
                    request_id: None,
                    class,
                    http_status: (class == ProviderFailureClass::RateLimit).then_some(429),
                    provider_code: (class == ProviderFailureClass::RateLimit)
                        .then(|| "native_rate_limit".into()),
                    retry_after_ms: (class == ProviderFailureClass::RateLimit).then_some(7000),
                }),
            });
            let plain = inner.chat(request()).await.err().unwrap();
            let registry = pioneer_provider::ProviderRegistry::new(|_| String::new());
            registry.insert("openrouter", inner.clone()).unwrap();
            let wrapped = registry.get_or_create("openrouter").unwrap();
            let mut stream = wrapped.stream_chat(request()).await.unwrap();
            let observation = ProviderAttemptObservation::new(wrapped.as_ref(), "fixture");
            for _ in 0..2 {
                observation.observe(&stream.next().await.unwrap().unwrap().usage.unwrap());
            }
            let enriched = stream.next().await.unwrap().err().unwrap();
            observation.observe_error(&enriched);
            observation.observe_error(&enriched);
            let translate = |provider: &dyn Provider, error: &anyhow::Error| {
                let ChatTurnError::ProviderFailure { failure, .. } = adapter_error_for_target(
                    FailureTarget::new("item", TurnItemType::Reasoning),
                    provider,
                    "fixture",
                    ProviderTransportKind::Stream,
                    stage,
                    "provider error",
                    error,
                ) else {
                    panic!("expected failure")
                };
                failure
            };
            let before = translate(inner.as_ref(), &plain);
            let after = translate(wrapped.as_ref(), &enriched);
            assert_eq!(after.class, class);
            assert_eq!(after.class, before.class);
            assert_eq!(after.http_status, before.http_status);
            assert_eq!(after.provider_code, before.provider_code);
            assert_eq!(after.retry_after_ms, before.retry_after_ms);
            if message.starts_with("OpenRouter API error 429") {
                assert_eq!(after.http_status, None);
                assert_eq!(after.provider_code.as_deref(), Some("rate_limit_exceeded"));
                assert_eq!(after.retry_after_ms, Some(2000));
            }
            if message.starts_with("OpenRouter API error 503") {
                assert_eq!(after.http_status, None);
            }
            assert_eq!(after.is_recoverable_hint, before.is_recoverable_hint);
            assert_eq!(after.stage, before.stage);
            assert_eq!(after.transport, before.transport);
            assert!(!after.message.unwrap().contains(message));
            let observed = observation.usage.lock().unwrap();
            assert_eq!(observed.generation_id.as_deref(), Some("gen-header"));
            assert_eq!(observed.input_tokens, None);
            assert_eq!(observed.output_tokens, Some(0));
            assert_eq!(observed.cache_read_input_tokens, Some(8));
        }
    }

    #[tokio::test]
    async fn native_openrouter_header_errors_keep_http_and_retry_hints_without_redaction_override()
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        for (status, class) in [
            (429, ProviderFailureClass::RateLimit),
            (503, ProviderFailureClass::Provider5xx),
        ] {
            for streaming in [false, true] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    // Read the complete request before closing the connection. Closing
                    // with unread request bytes can reset the socket on Linux, obscuring
                    // the response failure this fixture is intended to exercise.
                    let mut request = Vec::new();
                    loop {
                        let mut buffer = [0u8; 2048];
                        let count = socket.read(&mut buffer).await.unwrap();
                        assert!(count > 0, "fixture request ended before its body");
                        assert!(request.len() + count <= 8192, "fixture request too large");
                        request.extend_from_slice(&buffer[..count]);
                        if let Some(start) =
                            request.windows(4).position(|bytes| bytes == b"\r\n\r\n")
                        {
                            let header = std::str::from_utf8(&request[..start]).unwrap();
                            let length = header
                                .lines()
                                .find_map(|line| {
                                    let (name, value) = line.split_once(':')?;
                                    name.eq_ignore_ascii_case("content-length")
                                        .then(|| value.trim().parse::<usize>().unwrap())
                                })
                                .expect("fixture request Content-Length");
                            if request.len() >= start + 4 + length {
                                break;
                            }
                        }
                    }

                    let body = r#"{"error":{"code":"native_rejection","message":"SECRET_BODY retry-after: 2"}}"#;
                    socket.write_all(format!("HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nX-Generation-Id: gen-native-header\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                });
                // Native adapter + normal registry wrapper; no endpoint override
                // resolver, so the default non-redacting error path is exercised.
                let registry = pioneer_provider::ProviderRegistry::new(|_| String::new());
                registry
                    .insert(
                        "openrouter",
                        Arc::new(
                            pioneer_provider::providers::OpenRouterProvider::with_base_url(
                                "key", url,
                            ),
                        ),
                    )
                    .unwrap();
                let provider = registry.get_or_create("openrouter").unwrap();
                let request = ChatRequest {
                    tool_declarations: None,
                    service_mode: None,
                    model: "fixture".into(),
                    messages: vec![],
                    temperature: None,
                    max_tokens: None,
                    tools: None,
                    tool_choice: None,
                    parallel_tool_calls: None,
                    reasoning: None,
                    compiled_prompt: None,
                };
                let error = if streaming {
                    provider.stream_chat(request).await.err().unwrap()
                } else {
                    provider.chat(request).await.err().unwrap()
                };
                server.await.unwrap();
                let classification = provider.classify_failure(&error).unwrap();
                assert_eq!(classification.http_status, Some(status));
                let transport = if streaming {
                    ProviderTransportKind::Stream
                } else {
                    ProviderTransportKind::NonStream
                };
                let translate = |error: &anyhow::Error| {
                    let ChatTurnError::ProviderFailure { failure, .. } = adapter_error_for_target(
                        FailureTarget::new("item", TurnItemType::Reasoning),
                        provider.as_ref(),
                        "fixture",
                        transport,
                        ProviderFailureStage::Connect,
                        "provider error",
                        error,
                    ) else {
                        panic!("expected provider failure")
                    };
                    failure
                };
                let ChatTurnError::ProviderFailure {
                    failure: before, ..
                } = provider_failure_error_with_classification(
                    "item",
                    TurnItemType::Reasoning,
                    provider.name(),
                    "fixture",
                    transport,
                    ProviderFailureStage::Connect,
                    pioneer_provider::usage::classification_source(&error).to_string(),
                    Some(classification),
                )
                else {
                    panic!("expected failure")
                };
                let after = translate(&error);
                assert_eq!(after.class, class);
                assert_eq!(after.http_status, Some(status));
                assert_eq!(after.provider_code, None);
                assert_eq!(after.retry_after_ms, Some(2000));
                assert_eq!(after.class, before.class);
                assert_eq!(after.http_status, before.http_status);
                assert_eq!(after.provider_code, before.provider_code);
                assert_eq!(after.retry_after_ms, before.retry_after_ms);
                assert_eq!(after.is_recoverable_hint, before.is_recoverable_hint);
                assert!(!after.message.unwrap().contains("SECRET_BODY"));
                let usage = pioneer_provider::usage::error_usage(&error).unwrap();
                assert_eq!(usage.generation_id.as_deref(), Some("gen-native-header"));
                assert_eq!(usage.input_tokens, None);
                assert_eq!(usage.output_tokens, None);
            }
        }
    }

    async fn failure_from_overridden_endpoint(
        provider_name: &'static str,
        status: u16,
        message: &'static str,
        stream_request: bool,
    ) -> ProviderFailureDetails {
        failure_from_overridden_endpoint_body(provider_name, status, message, stream_request, None)
            .await
    }

    async fn failure_from_overridden_endpoint_body(
        provider_name: &'static str,
        status: u16,
        message: &'static str,
        stream_request: bool,
        response_body: Option<String>,
    ) -> ProviderFailureDetails {
        let headers = if provider_name == "openrouter" && response_body.is_none() {
            "X-Generation-Id: gen-private-header\r\n"
        } else {
            ""
        };
        failure_from_local_endpoint(
            provider_name,
            status,
            message,
            stream_request,
            response_body,
            true,
            headers,
            false,
        )
        .await
    }

    #[tokio::test]
    async fn provider_response_protocol_failures_only_offer_fallback_for_streams() {
        for (provider, stream_body, non_stream_body) in [
            ("openai", "data: {\"type\":\"unknown\"}\n\n", "{invalid}"),
            (
                "anthropic",
                "data: {\"type\":\"ping\",\"usage\":{}}\n\n",
                "{invalid}",
            ),
            ("vllm", "data: {invalid}\n\n", "{invalid}"),
            ("ollama", "{invalid}\n", "{invalid}"),
            ("openrouter", "data: {invalid}\n\n", "{invalid}"),
        ] {
            for (stream, body) in [(true, stream_body), (false, non_stream_body)] {
                let failure = failure_from_local_endpoint(
                    provider,
                    200,
                    "",
                    stream,
                    Some(body.into()),
                    true,
                    "",
                    false,
                )
                .await;
                assert_eq!(
                    failure.class,
                    ProviderFailureClass::ResponseProtocol,
                    "{provider}"
                );
                assert_eq!(failure.is_recoverable_hint, stream, "{provider}");
                assert_eq!(failure.http_status, None);
            }
        }
    }

    #[tokio::test]
    async fn anthropic_native_error_takes_precedence_on_successful_http_status() {
        use ProviderFailureClass::{ProviderRejected, RateLimit, ResponseProtocol};

        for (stream, body, expected, code) in [
            (
                true,
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"private_fixture\"},\"delta\":[]}\n\n",
                ProviderRejected,
                Some("invalid_request_error"),
            ),
            (
                false,
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"private_fixture"}}"#,
                RateLimit,
                Some("rate_limit_error"),
            ),
            (
                false,
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"private_fixture"},"content":[{"type":"text","text":"ignored"},{"type":"tool_use","id":"call_1","name":"read","input":{}}],"stop_reason":"tool_use"}"#,
                RateLimit,
                Some("rate_limit_error"),
            ),
            (
                false,
                r#"{"type":"error","error":{},"content":[{"type":"text","text":"ignored"}],"stop_reason":"end_turn"}"#,
                ResponseProtocol,
                None,
            ),
            (
                false,
                r#"{"type":"error","error":{"type":"rate_limit_error"},"content":[}"#,
                ResponseProtocol,
                None,
            ),
        ] {
            let failure = failure_from_local_endpoint(
                "anthropic",
                200,
                "",
                stream,
                Some(body.into()),
                true,
                "Request-Id: req-anthropic-fixture\r\n",
                false,
            )
            .await;
            assert_eq!(failure.class, expected, "stream={stream}");
            assert_eq!(failure.http_status, None);
            assert_eq!(failure.provider_code.as_deref(), code);
            if expected != RateLimit {
                assert!(!failure.is_recoverable_hint);
            }
            if !stream {
                assert_eq!(
                    failure.request_id.map(String::from).as_deref(),
                    Some("req-anthropic-fixture")
                );
            }
        }
    }

    #[tokio::test]
    async fn gemini_stream_and_json_preserve_native_error_and_prompt_block() {
        for (body, expected) in [
            (
                r#"{"type":"error","error":{"code":429},"candidates":[null]}"#,
                ProviderFailureClass::RateLimit,
            ),
            (
                r#"{"candidates":[null]}"#,
                ProviderFailureClass::ResponseProtocol,
            ),
            (
                r#"{"type":"error","error":{}}"#,
                ProviderFailureClass::ResponseProtocol,
            ),
            (
                r#"{"error":{"status":"FUTURE_ERROR"}}"#,
                ProviderFailureClass::ProviderRejected,
            ),
            (
                r#"{"promptFeedback":{"blockReason":"SAFETY"}}"#,
                ProviderFailureClass::ProviderRejected,
            ),
            (
                r#"{"type":"error"}"#,
                ProviderFailureClass::ResponseProtocol,
            ),
        ] {
            for stream in [false, true] {
                let body = if stream {
                    format!("data: {body}\n\n")
                } else {
                    body.to_owned()
                };
                let failure = failure_from_local_endpoint(
                    "gemini",
                    200,
                    "",
                    stream,
                    Some(body),
                    true,
                    "",
                    false,
                )
                .await;
                assert_eq!(failure.class, expected, "stream={stream}");
                assert_eq!(failure.http_status, None);
                if !stream && expected == ProviderFailureClass::ResponseProtocol {
                    assert!(!failure.is_recoverable_hint);
                }
            }
        }
    }

    #[tokio::test]
    async fn responses_failures_retain_original_responses_separately_from_public_messages() {
        use pioneer_protocol::{ProviderErrorReason as Reason, RecoveryDiagnostic};
        for (code, message, reason) in [
            (
                "invalid_request_error",
                "Item 'rs_private_payload' of type 'reasoning' was provided without its required following item.",
                Reason::ResponsesMissingRequiredItem,
            ),
            (
                "invalid_request_error",
                "No tool call found for function call output with call_id private_payload.",
                Reason::ResponsesUnpairedToolCall,
            ),
            (
                "invalid_request_error",
                "Missing required parameter: 'private_payload'.",
                Reason::MissingRequiredParameter,
            ),
            (
                "invalid_request_error",
                "Unsupported parameter: 'private_payload'.",
                Reason::UnsupportedParameter,
            ),
            (
                "unsupported_value",
                "private_payload https://private.example/?key=secret",
                Reason::InvalidParameterValue,
            ),
            (
                "invalid_type",
                "private_payload https://private.example/?key=secret",
                Reason::InvalidParameterType,
            ),
            (
                "private_payload",
                "private_payload https://private.example/?key=secret",
                Reason::Unmapped,
            ),
        ] {
            for stream in [false, true] {
                let body = format!(
                    "  {}\n",
                    serde_json::json!({"error":{
                        "type":"invalid_request_error", "code":code,
                        "message":message, "param":"private_payload"
                    }})
                );
                let failure = failure_from_local_endpoint(
                    "openai",
                    400,
                    "",
                    stream,
                    Some(body.clone()),
                    true,
                    "X-Request-Id: req_diag_fixture\r\n",
                    false,
                )
                .await;
                assert_eq!(
                    failure.class,
                    ProviderFailureClass::MalformedProviderRequest
                );
                assert_eq!(failure.http_status, Some(400));
                assert!(!failure.is_recoverable_hint);
                assert_eq!(failure.error_reason, Some(reason));
                assert_eq!(
                    failure.request_id.clone().map(String::from).as_deref(),
                    Some("req_diag_fixture")
                );
                let diagnostic = RecoveryDiagnostic::provider(&failure);
                let raw = diagnostic
                    .last_failure
                    .as_ref()
                    .unwrap()
                    .raw_response
                    .as_ref()
                    .unwrap();
                assert_eq!(raw.body, body);
                assert!(!raw.truncated);
                assert_eq!(failure.raw_response.as_ref(), Some(raw));
                let stored = serde_json::to_string(&diagnostic).unwrap();
                assert_eq!(
                    serde_json::from_str::<RecoveryDiagnostic>(&stored).unwrap(),
                    diagnostic
                );
                assert!(
                    diagnostic
                        .public_message()
                        .contains(reason.public_description())
                );
                for safe in [
                    diagnostic.public_message(),
                    format!("{failure:?} {diagnostic:?}"),
                ] {
                    assert!(!safe.contains("private_payload"));
                    assert!(!safe.contains("private.example"));
                    assert!(!safe.contains("key=secret"));
                }
            }
        }
        // Distinct transport shapes must retain the actual body/event rather
        // than reconstructing JSON or retaining only recognized error fields.
        let native = r#"{ "type":"error", "message":"unknown private_payload", "extra":42 }"#;
        let failed = r#"{ "status":"failed", "error":{"message":"private_payload"} }"#;
        let failed_event = format!(r#"{{ "type":"response.failed", "response":{failed} }}"#);
        let long_response = format!("{} retained_tail", "private_payload ".repeat(2048));
        let oversized = "x".repeat(pioneer_protocol::ProviderErrorResponse::MAX_BYTES + 1);
        for (status, stream, body, expected, truncated, interrupted) in [
            (
                400,
                false,
                "upstream private_payload".to_owned(),
                "upstream private_payload".to_owned(),
                false,
                false,
            ),
            (
                400,
                false,
                long_response.clone(),
                long_response,
                false,
                false,
            ),
            (
                400,
                true,
                oversized.clone(),
                oversized[..oversized.len() - 1].to_owned(),
                true,
                false,
            ),
            (
                400,
                false,
                "partial private_payload".to_owned(),
                "partial private_payload".to_owned(),
                true,
                true,
            ),
            (
                200,
                false,
                failed.to_owned(),
                failed.to_owned(),
                false,
                false,
            ),
            (
                200,
                true,
                format!("data: {native}\n\n"),
                native.to_owned(),
                false,
                false,
            ),
            (
                200,
                true,
                format!("data: {failed_event}\n\n"),
                failed_event,
                false,
                false,
            ),
        ] {
            let wire_body = body.clone();
            let failure = failure_from_local_endpoint(
                "openai",
                status,
                "",
                stream,
                Some(body),
                true,
                "",
                interrupted,
            )
            .await;
            let diagnostic = RecoveryDiagnostic::provider(&failure);
            let raw = diagnostic
                .last_failure
                .as_ref()
                .unwrap()
                .raw_response
                .as_ref()
                .unwrap();
            assert_eq!(raw.body, expected);
            assert_eq!(raw.truncated, truncated);
            assert!(raw.processing_error.is_none());
            assert_eq!(
                raw.stream_context.as_deref(),
                (status == 200 && stream).then_some(wire_body.as_str())
            );
            assert!(!diagnostic.public_message().contains("private_payload"));
        }
    }

    // Injected adapter fixtures use the required authority wrapper without
    // custom-endpoint redaction masking leaks in standard diagnostics.
    async fn failure_from_local_endpoint(
        provider_name: &'static str,
        status: u16,
        message: &'static str,
        stream_request: bool,
        response_body: Option<String>,
        redacted: bool,
        headers: &'static str,
        truncated_transport: bool,
    ) -> ProviderFailureDetails {
        failure_from_local_response(
            provider_name,
            "fixture",
            status,
            message,
            stream_request,
            response_body.map(String::into_bytes),
            redacted,
            headers,
            truncated_transport,
        )
        .await
    }

    async fn failure_from_local_response(
        provider_name: &'static str,
        model: &'static str,
        status: u16,
        message: &'static str,
        stream_request: bool,
        response_body: Option<Vec<u8>>,
        redacted: bool,
        headers: &'static str,
        truncated_transport: bool,
    ) -> ProviderFailureDetails {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            failure_from_local_response_inner(
                provider_name,
                model,
                status,
                message,
                stream_request,
                response_body,
                redacted,
                headers,
                truncated_transport,
            ),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "local provider failure fixture exceeded its deadline: provider={provider_name}, status={status}, stream={stream_request}, redacted={redacted}, truncated={truncated_transport}"
            )
        })
    }

    async fn failure_from_local_response_inner(
        provider_name: &'static str,
        model: &'static str,
        status: u16,
        message: &'static str,
        stream_request: bool,
        response_body: Option<Vec<u8>>,
        redacted: bool,
        headers: &'static str,
        truncated_transport: bool,
    ) -> ProviderFailureDetails {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener_address = listener.local_addr().unwrap();
        let secret = "override-private-token";
        let url = format!("http://{}/{secret}/v1", listener.local_addr().unwrap());
        let echoed_url = url.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Read the complete request before closing the connection. Closing
            // with unread request bytes can reset the socket on Linux, obscuring
            // the response failure this fixture is intended to exercise.
            let mut request = Vec::new();
            loop {
                let mut buffer = [0u8; 2048];
                let count = stream.read(&mut buffer).await.unwrap();
                assert!(count > 0, "fixture request ended before its body");
                assert!(request.len() + count <= 8192, "fixture request too large");
                request.extend_from_slice(&buffer[..count]);
                if let Some(start) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let header = std::str::from_utf8(&request[..start]).unwrap();
                    let length = header
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .expect("fixture request Content-Length");
                    if request.len() >= start + 4 + length {
                        break;
                    }
                }
            }
            let body = response_body.unwrap_or_else(|| {
                serde_json::json!({
                    "error": {"message": format!("{message} at {echoed_url}")}
                })
                .to_string()
                .into_bytes()
            });
            stream.write_all(format!(
                "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
                body.len() + usize::from(truncated_transport) * 100
            ).as_bytes()).await.unwrap();
            // A bounded reader can close immediately after seeing Content-Length.
            let _ = stream.write_all(&body).await;
        });
        let registry = pioneer_provider::ProviderRegistry::new_scoped_fallible_with_timeout_policy_proxy_and_base_url(
            |_, _| Ok("key".into()), |_, _| Ok(None),
            move |_, _| Ok(Some(url.clone())), ProviderTimeoutPolicy::default(),
        );
        let provider: Arc<dyn Provider> = if provider_name == "azure-openai" {
            // Use an explicit deployment so this fixture does not depend on
            // process environment or production Azure credentials.
            pioneer_provider::ProviderRegistry::with_provider(
                provider_name,
                Arc::new(
                    pioneer_provider::providers::AzureOpenAiProvider::with_base_url_and_timeout_policy(
                        "key",
                        "fixture-resource",
                        "fixture-deployment",
                        format!("http://{listener_address}"),
                        ProviderTimeoutPolicy::default(),
                    ),
                ),
            )
            .get_or_create(provider_name)
            .unwrap()
        } else if redacted {
            registry
                .get_or_create_for_workspace("fixture-workspace", provider_name)
                .unwrap()
        } else {
            assert_eq!(provider_name, "openrouter");
            // A raw adapter lacks the authority scope needed during input
            // preparation and would fail before connecting to the fixture.
            // Injecting it supplies that scope while leaving redaction disabled.
            pioneer_provider::ProviderRegistry::with_provider(
                "openrouter",
                Arc::new(
                    pioneer_provider::providers::OpenRouterProvider::with_base_url(
                        "key",
                        format!("http://{}/v1", listener_address),
                    ),
                ),
            )
            .get_or_create("openrouter")
            .unwrap()
        };
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: model.into(),
            messages: vec![pioneer_provider::ChatMessage::user("hello")],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        let error = if stream_request {
            match provider.stream_chat(request).await {
                Err(error) => error,
                Ok(mut stream) => {
                    use futures_util::StreamExt;
                    loop {
                        if let Err(error) = stream.next().await.expect("error event expected") {
                            break error;
                        }
                    }
                }
            }
        } else {
            provider.chat(request).await.err().unwrap()
        };
        server.await.unwrap();
        if provider_name == "openrouter" && headers.contains("gen-private-header") {
            let usage = pioneer_provider::usage::error_usage(&error).unwrap();
            assert_eq!(usage.generation_id.as_deref(), Some("gen-private-header"));
            assert_eq!(usage.input_tokens, None);
        }
        // Anyhow wraps usage in a context whose standard Error type differs
        // from the metadata type. Check the original adapter cause chain.
        let mut source = pioneer_provider::usage::classification_source(&error).source();
        while let Some(cause) = source {
            assert!(
                cause.is::<pioneer_provider::failure::ProviderStreamIncomplete>()
                    || (provider_name == "anthropic"
                        && cause.is::<pioneer_provider::failure::AnthropicStreamError>())
            );
            source = cause.source();
        }
        assert!(!error.chain().any(
            |cause| cause.is::<std::string::FromUtf8Error>() || cause.is::<serde_json::Error>()
        ));
        assert!(!format!("{error:#?}").contains("private_fixture"));
        assert!(!format!("{error:#?}").contains(secret));
        assert!(
            !error
                .chain()
                .any(|cause| format!("{cause:?}").contains(secret))
        );
        let error = error.context("provider call context");
        let ChatTurnError::ProviderFailure { failure, .. } = adapter_error_for_target(
            FailureTarget::new("item", TurnItemType::Reasoning),
            provider.as_ref(),
            model,
            if stream_request {
                ProviderTransportKind::Stream
            } else {
                ProviderTransportKind::NonStream
            },
            if status == 200 && stream_request {
                ProviderFailureStage::MidStream
            } else {
                ProviderFailureStage::Connect
            },
            "provider request failed",
            &error,
        ) else {
            panic!("expected provider failure")
        };
        assert!(!format!("{failure:?}").contains(secret));
        let mut public_fields = failure.clone();
        public_fields.raw_response = None;
        assert!(
            !serde_json::to_string(&public_fields)
                .unwrap()
                .contains(secret)
        );
        failure
    }

    #[tokio::test]
    async fn completed_native_response_waits_for_durable_history_acknowledgement() {
        let hub = AgentEventHub::new();
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let state = pioneer_provider::ProviderReplayState::for_model(
            "gemini",
            "fixture",
            serde_json::json!({"schema_version":2,"parts":[{"text":"answer","thoughtSignature":"signed"}]}),
        );
        let envelope = completed_envelope(
            "request-round".into(),
            "answer".into(),
            "",
            Some(&state),
            vec![final_copy("final", "answer")],
        );
        let publish = persist_completed_response(&hub, "thread", "turn", &envelope);
        let receive = async {
            let AgentDurableEvent::TurnProviderHistoryAppended {
                payload, item_id, ..
            } = receiver.recv().await.unwrap()
            else {
                panic!("expected canonical history");
            };
            assert_eq!(item_id, "request-round");
            let envelope: pioneer_provider::CanonicalProviderRoundEnvelope =
                serde_json::from_value(payload).unwrap();
            assert_eq!(
                envelope.message.provider_replay_state.as_ref(),
                Some(&state)
            );
            assert!(envelope.calls.is_empty());
            receiver.acknowledge_last(Ok(()));
        };
        let (result, ()) = tokio::join!(publish, receive);
        result.unwrap();
    }

    #[tokio::test]
    async fn openrouter_agent_deadlines_keep_request_owned_ids_without_progress_chunks() {
        use pioneer_protocol::RecoveryDiagnostic;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for agent_round in [false, true] {
            for custom_endpoint in [false, true] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}/v1", listener.local_addr().unwrap());
                let server = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    for _ in 0..4 {
                        let (mut socket, _) = listener.accept().await.unwrap();
                        connections.spawn(async move {
                            let mut request = Vec::new();
                            let model = loop {
                                let mut buffer = [0; 2048];
                                let count = socket.read(&mut buffer).await.unwrap();
                                assert!(count > 0 && request.len() + count <= 8192);
                                request.extend_from_slice(&buffer[..count]);
                                if let Some(start) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                                    if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&request[start + 4..]) {
                                        break body["model"].as_str().unwrap().to_owned();
                                    }
                                }
                            };
                            let header = if model == "none" { "" } else { "X-Generation-Id: gen-header\r\n" };
                            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 1000000\r\n{header}\r\n").as_bytes()).await.unwrap();
                            if model == "body" {
                                socket.write_all(b"data: {\"id\":\"gen-body\",\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n").await.unwrap();
                            } else if model == "id_only" {
                                socket.write_all(b"data: {\"id\":\"gen-id_only\",\"choices\":[]}\n\ndata: {\"id\":\"https://private_fixture\",\"choices\":[]}\n\n").await.unwrap();
                            }
                            // Stay open until the agent deadline cancels this request.
                            let mut buffer = [0; 1];
                            let _ = socket.read(&mut buffer).await;
                        });
                    }
                    while let Some(result) = connections.join_next().await {
                        result.unwrap();
                    }
                });
                let mut policy = ProviderTimeoutPolicy::default();
                policy.first_chunk_timeout = std::time::Duration::from_millis(500);
                policy.inter_chunk_idle_timeout = std::time::Duration::from_millis(100);
                let registry = if custom_endpoint {
                    pioneer_provider::ProviderRegistry::new_scoped_fallible_with_timeout_policy_proxy_and_base_url(
                        |_, _| Ok("key".into()), |_, _| Ok(None),
                        move |_, _| Ok(Some(url.clone())), policy,
                    )
                } else {
                    // Exercise the authority wrapper with its standard-endpoint
                    // behavior as well as the custom-endpoint redaction above.
                    pioneer_provider::ProviderRegistry::with_provider("openrouter",
                        Arc::new(pioneer_provider::providers::OpenRouterProvider::with_base_url_and_timeout_policy("key", url, policy)))
                };
                let provider = registry
                    .get_or_create_for_workspace("fixture", "openrouter")
                    .unwrap();
                // Same provider, concurrent requests, including a request with no ID.
                let calls = ["header", "body", "id_only", "none"]
                    .into_iter()
                    .map(|model| {
                        let provider = provider.clone();
                        async move {
                            let hub = AgentEventHub::new();
                            let mut events = hub.take_durable_receiver().await.unwrap();
                            let acknowledger = tokio::spawn(async move {
                                while events.recv().await.is_some() {
                                    events.acknowledge_last(Ok(()));
                                }
                            });
                            let request = ChatRequest {
                                tool_declarations: None,
                                service_mode: None,
                                model: model.to_owned(),
                                messages: vec![pioneer_provider::ChatMessage::user("hello")],
                                temperature: None,
                                max_tokens: None,
                                tools: None,
                                tool_choice: None,
                                parallel_tool_calls: None,
                                reasoning: None,
                                compiled_prompt: None,
                            };
                            let result = if agent_round {
                                request_agent_round(
                                    &provider, request, "ws", "thread", model, "thinking", false,
                                    policy, &hub,
                                )
                                .await
                                .map(|_| ())
                            } else {
                                stream_provider_response(
                                    &provider, request, "ws", "thread", model, "thinking",
                                    "message", policy, &hub,
                                )
                                .await
                                .map(|_| ())
                            };
                            acknowledger.abort();
                            let _ = acknowledger.await;
                            let Err(ChatTurnError::ProviderFailure { failure, .. }) = result else {
                                panic!("agent timeout expected");
                            };
                            assert_eq!(failure.class, ProviderFailureClass::StreamStall);
                            assert_eq!(
                                failure.stage,
                                if model == "body" {
                                    ProviderFailureStage::MidStream
                                } else {
                                    ProviderFailureStage::FirstChunk
                                }
                            );
                            assert_eq!(failure.transport, ProviderTransportKind::Stream);
                            assert_eq!(failure.http_status, None);
                            assert!(failure.error_reason.is_none());
                            assert!(failure.is_recoverable_hint);
                            let expected = match model {
                                "header" => Some("gen-header"),
                                "body" => Some("gen-body"),
                                "id_only" => Some("gen-id_only"),
                                _ => None,
                            };
                            let diagnostic = RecoveryDiagnostic::provider(&failure);
                            assert_eq!(
                                diagnostic
                                    .last_failure
                                    .as_ref()
                                    .unwrap()
                                    .request_id
                                    .clone()
                                    .map(String::from)
                                    .as_deref(),
                                expected
                            );
                            if let Some(id) = expected {
                                assert!(!diagnostic.public_message().contains(id));
                            }
                            assert!(
                                !serde_json::to_string(&failure)
                                    .unwrap()
                                    .contains("private_fixture")
                            );
                        }
                    });
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    futures_util::future::join_all(calls),
                )
                .await
                .unwrap();
                server.abort();
                let _ = server.await;
            }
        }
    }

    #[tokio::test]
    async fn openrouter_post_header_failures_keep_facts_and_discard_owned_response_bytes() {
        use pioneer_protocol::RecoveryDiagnostic;
        for redacted in [false, true] {
            for (body, truncated, expected) in [
                (
                    vec![b'x'; 16 * 1024 + 1],
                    false,
                    ProviderFailureClass::Provider5xx,
                ),
                (
                    b"private_fixture incomplete response".to_vec(),
                    true,
                    if redacted {
                        ProviderFailureClass::NetworkTransient
                    } else {
                        ProviderFailureClass::Unknown
                    },
                ),
                (
                    [b"private_fixture ".as_slice(), &[0xff]].concat(),
                    false,
                    ProviderFailureClass::Unknown,
                ),
            ] {
                let failure = failure_from_local_response(
                    "openrouter",
                    "fixture",
                    502,
                    "",
                    false,
                    Some(body),
                    redacted,
                    "X-Generation-Id: gen-header\r\nRetry-After: 3\r\n",
                    truncated,
                )
                .await;
                assert_eq!(failure.class, expected);
                assert_eq!(failure.http_status, Some(502));
                assert_eq!(failure.retry_after_ms, Some(3000));
                assert!(failure.error_reason.is_none());
                let diagnostic = RecoveryDiagnostic::provider(&failure);
                let last = diagnostic.last_failure.unwrap();
                assert_eq!(
                    last.request_id.map(String::from).as_deref(),
                    Some("gen-header")
                );
                assert_eq!(last.retry_after_ms, Some(3000));
                assert_eq!(last.http_status, Some(502));
            }
            for (body, expected_id, class) in [
                (
                    "private_fixture invalid JSON",
                    "gen-header",
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    r#"{"id":"gen-body","choices":"private_fixture"}"#,
                    "gen-body",
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    r#"{"id":"gen-body","choices":[{"finish_reason":"tool_calls","message":{"tool_calls":[{"id":"call-1","function":{"arguments":{"text":"private_fixture"}}}]}}]}"#,
                    "gen-body",
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    r#"{"id":"https://private_fixture","choices":[]}"#,
                    "gen-header",
                    ProviderFailureClass::Unknown,
                ),
                (
                    r#"{"id":"gen-body","choices":[]}"#,
                    "gen-body",
                    ProviderFailureClass::Unknown,
                ),
                (
                    r#"{"id":"gen-body","choices":[{"message":{"content":""}}]}"#,
                    "gen-body",
                    ProviderFailureClass::Unknown,
                ),
            ] {
                let failure = failure_from_local_response(
                    "openrouter",
                    "fixture",
                    200,
                    "",
                    false,
                    Some(body.as_bytes().to_vec()),
                    redacted,
                    "X-Generation-Id: gen-header\r\nRetry-After: 3\r\n",
                    false,
                )
                .await;
                assert_eq!(failure.class, class);
                assert_eq!(failure.http_status, None);
                assert!(failure.error_reason.is_none());
                assert_eq!(failure.retry_after_ms, Some(3000));
                let diagnostic = RecoveryDiagnostic::provider(&failure);
                assert!(!diagnostic.public_message().contains(expected_id));
                let last = diagnostic.last_failure.unwrap();
                assert_eq!(
                    last.request_id.map(String::from).as_deref(),
                    Some(expected_id)
                );
                assert_eq!(last.http_status, None);
                assert_eq!(last.retry_after_ms, Some(3000));
            }
        }
    }

    #[tokio::test]
    async fn buffered_chat_checks_native_error_before_normalizing_success() {
        use serde_json::json;

        let choices = json!([{"message":{"content":"visible"},"finish_reason":"stop"}]);
        let rate_limit = json!({"code":429,"message":"rate limit private_fixture"});
        for (provider, model) in [
            ("openai", "gpt-audio"),
            ("azure-openai", "fixture"),
            ("copilot", "fixture"),
            ("glm", "fixture"),
            ("telnyx", "fixture"),
            ("vllm", "fixture"),
            ("openrouter", "fixture"),
        ] {
            for (body, expected) in [
                (json!({"error":rate_limit}), ProviderFailureClass::RateLimit),
                (
                    json!({"error":rate_limit,"choices":choices}),
                    ProviderFailureClass::RateLimit,
                ),
                (
                    json!({"choices":[{"message":null}],"error":rate_limit}),
                    ProviderFailureClass::RateLimit,
                ),
                (
                    json!({"choices":[{"message":null}]}),
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    json!({"type":"error","choices":choices}),
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    json!({"object":"error","choices":choices}),
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    json!({"object":"error","error":null,"choices":choices}),
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    json!({"type":"error","error":{},"choices":choices}),
                    ProviderFailureClass::ResponseProtocol,
                ),
                (
                    json!({"error":{"type":"future_error"},"choices":choices}),
                    ProviderFailureClass::ProviderRejected,
                ),
                (
                    json!({"object":"error","error":rate_limit,"choices":choices}),
                    ProviderFailureClass::RateLimit,
                ),
                (
                    json!({"choices":[{"finish_reason":"tool_calls","message":{
                        "tool_calls":[{"id":"call-1","type":"function","function":{
                            "arguments":{"text":"private_fixture"}
                        }}]
                    }}]}),
                    ProviderFailureClass::ResponseProtocol,
                ),
            ] {
                let failure = failure_from_local_response(
                    provider,
                    model,
                    200,
                    "",
                    false,
                    Some(body.to_string().into_bytes()),
                    true,
                    "",
                    false,
                )
                .await;
                assert_eq!(failure.class, expected, "{provider}");
                assert_eq!(failure.http_status, None, "{provider}");
                assert_eq!(failure.transport, ProviderTransportKind::NonStream);
                assert_eq!(failure.stage, ProviderFailureStage::Connect);
                if expected == ProviderFailureClass::ResponseProtocol {
                    assert!(!failure.is_recoverable_hint, "{provider}");
                }
            }
        }
    }

    #[tokio::test]
    async fn standard_openrouter_error_envelopes_reach_recovery_without_raw_metadata() {
        use pioneer_protocol::{ProviderErrorReason, RecoveryDiagnostic};
        for stream in [false, true] {
            for metadata in [
                None,
                Some(
                    serde_json::json!({"error_type": "provider_unavailable", "raw": "private_fixture"}),
                ),
                Some(serde_json::json!({"error_type": "private_fixture"})),
                Some(serde_json::json!("private_fixture")),
                Some(serde_json::json!(["private_fixture"])),
                Some(serde_json::json!({"error_type": {"private_fixture": true}})),
            ] {
                let known = metadata.as_ref().and_then(|value| value.get("error_type"))
                    == Some(&serde_json::json!("provider_unavailable"));
                let mut envelope = serde_json::json!({"id": "gen-fixture", "error": {
                    "code": 502, "message": "Provider returned an empty response override-private-token"
                }});
                if let Some(metadata) = metadata {
                    envelope["error"]["metadata"] = metadata;
                }
                // Non-streaming HTTP 200 intentionally has no choices.
                let body = if stream {
                    format!("data: {envelope}\n\n")
                } else {
                    envelope.to_string()
                };
                let failure = failure_from_local_endpoint(
                    "openrouter",
                    200,
                    "",
                    stream,
                    Some(body),
                    false,
                    "",
                    false,
                )
                .await;
                assert_eq!(failure.class, ProviderFailureClass::Provider5xx);
                assert_eq!(failure.http_status, None);
                assert_eq!(
                    failure
                        .request_id
                        .as_ref()
                        .map(|id| String::from(id.clone()))
                        .as_deref(),
                    Some("gen-fixture")
                );
                let diagnostic = RecoveryDiagnostic::provider(&failure);
                assert!(!diagnostic.public_message().contains("gen-fixture"));
                assert_eq!(
                    diagnostic.last_failure.as_ref().unwrap().error_reason,
                    known.then_some(ProviderErrorReason::ProviderUnavailable)
                );
                for value in [
                    serde_json::to_string(&failure).unwrap(),
                    serde_json::to_string(&diagnostic).unwrap(),
                    diagnostic.public_message(),
                ] {
                    assert!(!value.contains("private_fixture"));
                    assert!(!value.contains("override-private-token"));
                }
            }
        }
        let unavailable = serde_json::json!({"error_type":"provider_unavailable"});
        for (payload, expected_class, expected_reason) in [
            (
                serde_json::json!({"code":403,"metadata":unavailable}),
                ProviderFailureClass::AuthOrPermission,
                Some(ProviderErrorReason::ProviderUnavailable),
            ),
            (
                serde_json::json!({"metadata":unavailable}),
                ProviderFailureClass::ProviderRejected,
                Some(ProviderErrorReason::ProviderUnavailable),
            ),
            (
                serde_json::json!({"metadata":{"error_type":"future_code"}}),
                ProviderFailureClass::ResponseProtocol,
                None,
            ),
        ] {
            let choice_error = serde_json::json!({
                "id":"gen-fixture", "object":"error", "choices":[{"error":payload}],
            });
            for stream in [false, true] {
                let body = if stream {
                    format!("data: {choice_error}\n\n")
                } else {
                    choice_error.to_string()
                };
                let failure = failure_from_local_endpoint(
                    "openrouter",
                    200,
                    "",
                    stream,
                    Some(body),
                    true,
                    "",
                    false,
                )
                .await;
                assert_eq!(failure.class, expected_class, "stream={stream}");
                assert_eq!(failure.http_status, None);
                let last = RecoveryDiagnostic::provider(&failure).last_failure.unwrap();
                assert_eq!(last.http_status, None);
                assert_eq!(last.error_reason, expected_reason);
            }
        }
    }

    #[tokio::test]
    async fn openrouter_generation_ids_survive_header_fallback_and_stream_failures() {
        use pioneer_protocol::RecoveryDiagnostic;
        for (id, headers, expected) in [
            (None, "X-Generation-Id: gen-header\r\n", "gen-header"),
            (
                Some("https://private_fixture"),
                "X-Generation-Id: gen-header\r\nX-Request-Id: req-header\r\n",
                "gen-header",
            ),
            (
                Some("gen-body"),
                "X-Generation-Id: gen-header\r\n",
                "gen-body",
            ),
            (
                None,
                "X-Generation-Id: invalid\r\nX-Request-Id: req-header\r\n",
                "req-header",
            ),
        ] {
            let body = serde_json::json!({"id": id, "error":{"code":502}}).to_string();
            let failure = failure_from_local_endpoint(
                "openrouter",
                502,
                "",
                false,
                Some(body),
                false,
                headers,
                false,
            )
            .await;
            assert_eq!(
                RecoveryDiagnostic::provider(&failure)
                    .last_failure
                    .unwrap()
                    .request_id
                    .map(String::from)
                    .as_deref(),
                Some(expected)
            );
        }
        for (suffix, truncated_transport, class) in [
            ("", false, ProviderFailureClass::StreamTruncated),
            ("", true, ProviderFailureClass::StreamTruncated),
            ("data: {", false, ProviderFailureClass::StreamTruncated),
            (
                "data: {\"id\":\"https://private_fixture\",\"choices\":[]}\n\n",
                false,
                ProviderFailureClass::StreamTruncated,
            ),
            (
                "data: {\"id\": \"private_fixture\", \"choices\": \"private_fixture\"}\n\n",
                false,
                ProviderFailureClass::ResponseProtocol,
            ),
        ] {
            let body = format!("data: {{\"id\":\"gen-body\",\"choices\":[]}}\n\n{suffix}");
            let failure = failure_from_local_endpoint(
                "openrouter",
                200,
                "",
                true,
                Some(body),
                false,
                "X-Generation-Id: gen-header\r\n",
                truncated_transport,
            )
            .await;
            assert_eq!(failure.class, class);
            assert_eq!(failure.http_status, None);
            let diagnostic = RecoveryDiagnostic::provider(&failure);
            assert_eq!(
                diagnostic
                    .last_failure
                    .unwrap()
                    .request_id
                    .map(String::from)
                    .as_deref(),
                Some("gen-body")
            );
        }
    }

    #[tokio::test]
    async fn openrouter_typed_http_and_sse_facts_reach_safe_recovery_diagnostics() {
        use pioneer_protocol::{ProviderErrorReason, ProviderRequestId, RecoveryDiagnostic};
        for stream in [false, true] {
            for (code, id, expected_reason, expected_id) in [
                (
                    Some("provider_unavailable"),
                    "gen-fixture_123",
                    Some(ProviderErrorReason::ProviderUnavailable),
                    true,
                ),
                (None, "gen-fixture_123", None, true),
                (Some("future-secret-value"), "gen-fixture_123", None, true),
                (
                    Some("provider_overloaded"),
                    "https://secret.example?token=credential",
                    Some(ProviderErrorReason::ProviderOverloaded),
                    false,
                ),
            ] {
                let envelope = serde_json::json!({
                    "id": id,
                    "error": {
                        "message": "JSON error injected into SSE stream retry-after: 2 override-private-token",
                        "code": 502,
                        "type": "provider_overloaded",
                        "metadata": {"error_type": code, "raw": "credential /private/request history", "provider_code": "secret-value"}
                    }
                });
                let body = if stream {
                    let mut error_envelope = envelope.clone();
                    error_envelope.as_object_mut().unwrap().remove("id");
                    format!(
                        "data: {}\n\ndata: {error_envelope}\n\n",
                        serde_json::json!({"id": id, "choices": []})
                    )
                } else {
                    envelope.to_string()
                };
                let failure = failure_from_overridden_endpoint_body(
                    "openrouter",
                    if stream { 200 } else { 502 },
                    "",
                    stream,
                    Some(body),
                )
                .await;
                assert_eq!(failure.class, ProviderFailureClass::Provider5xx);
                assert_eq!(failure.http_status, (!stream).then_some(502));
                assert_eq!(failure.retry_after_ms, Some(2000));
                assert_eq!(
                    failure.stage,
                    if stream {
                        ProviderFailureStage::MidStream
                    } else {
                        ProviderFailureStage::Connect
                    }
                );
                assert_eq!(failure.error_reason, expected_reason);
                assert_eq!(failure.request_id, expected_id.then(|| ProviderRequestId::try_from("gen-fixture_123".to_owned()).unwrap()));
                let diagnostic = RecoveryDiagnostic::provider(&failure);
                assert_eq!(
                    diagnostic.last_failure.as_ref().unwrap().error_reason,
                    expected_reason
                );
                assert_eq!(
                    diagnostic.last_failure.as_ref().unwrap().request_id,
                    failure.request_id
                );
                let public = diagnostic.public_message();
                if let Some(reason) = expected_reason {
                    assert!(public.contains(reason.public_description()));
                } else {
                    assert!(!public.contains("overloaded"));
                }
                assert!(!public.contains("gen-fixture"));
                let stored = serde_json::to_string(&failure).unwrap();
                let safe = serde_json::to_string(&diagnostic).unwrap();
                for secret in [
                    "credential",
                    "secret.example",
                    "future-secret",
                    "secret-value",
                    "override-private-token",
                    "/private",
                    "history",
                ] {
                    assert!(!stored.contains(secret));
                    assert!(!safe.contains(secret));
                }
            }
        }
    }

    #[tokio::test]
    async fn provider_http_facts_survive_error_body_failures_to_recovery_details() {
        use pioneer_protocol::RecoveryDiagnostic;
        // One representative per distinct adapter; vllm uses the shared Chat
        // compatible path, and deepseek delegates classification to that path.
        for (provider, model) in [
            ("openai", "gpt-audio"),
            ("anthropic", "fixture"),
            ("gemini", "fixture"),
            ("glm", "fixture"),
            ("copilot", "fixture"),
            ("telnyx", "fixture"),
            ("ollama", "fixture"),
            ("vllm", "fixture"),
            ("deepseek", "fixture"),
        ] {
            for stream in [false, true] {
                for (status, body, truncated, class) in [
                    (
                        408,
                        b"private_fixture".to_vec(),
                        true,
                        ProviderFailureClass::NetworkTransient,
                    ),
                    (
                        408,
                        b"private_fixture".to_vec(),
                        false,
                        ProviderFailureClass::Unknown,
                    ),
                    (408, vec![0xff], false, ProviderFailureClass::Unknown),
                    (
                        403,
                        b"private_fixture forbidden".to_vec(),
                        false,
                        ProviderFailureClass::AuthOrPermission,
                    ),
                    (
                        403,
                        b"private_fixture".to_vec(),
                        true,
                        ProviderFailureClass::AuthOrPermission,
                    ),
                    (
                        403,
                        vec![0xff],
                        false,
                        ProviderFailureClass::AuthOrPermission,
                    ),
                    (
                        403,
                        vec![b'x'; 16 * 1024 + 1],
                        false,
                        ProviderFailureClass::ProviderRejected,
                    ),
                    (
                        503,
                        b"private_fixture body mentions 403".to_vec(),
                        true,
                        ProviderFailureClass::Provider5xx,
                    ),
                    (
                        429,
                        b"private_fixture body mentions 403".to_vec(),
                        false,
                        ProviderFailureClass::RateLimit,
                    ),
                ] {
                    // Shared semantics are owned by the OpenAI / compatible
                    // rows; other rows protect their adapter wiring only.
                    if !matches!(provider, "openai" | "vllm") && !(status == 403 && truncated) {
                        continue;
                    }
                    let failure = failure_from_local_response(
                        provider,
                        model,
                        status,
                        "",
                        stream,
                        Some(body),
                        true,
                        "Retry-After: 7\r\n",
                        truncated,
                    )
                    .await;
                    assert_eq!(failure.http_status, Some(status), "{provider}");
                    assert_eq!(failure.class, class, "{provider}");
                    assert_eq!(failure.stage, ProviderFailureStage::Connect);
                    assert_eq!(failure.retry_after_ms, Some(7000));
                    let last = RecoveryDiagnostic::provider(&failure).last_failure.unwrap();
                    assert_eq!(last.http_status, Some(status));
                    assert_eq!(last.retry_after_ms, Some(7000));
                    if status == 408 {
                        // Only a real body-read network failure restores the
                        // old retry hint; complete/local decode failures do not.
                        assert_eq!(failure.is_recoverable_hint, truncated);
                        assert_eq!(last.class, class);
                        assert_eq!(last.stage, ProviderFailureStage::Connect);
                    }
                    assert!(
                        !serde_json::to_string(&failure)
                            .unwrap()
                            .contains("private_fixture")
                    );
                }
            }
        }
    }

    #[test]
    fn local_and_native_403_text_cannot_invent_http_response_facts() {
        let provider = pioneer_provider::providers::OpenAiProvider::new("fixture");
        for error in [
            anyhow::anyhow!("connection reset by peer; local diagnostic 403"),
            anyhow::Error::from(pioneer_provider::failure::AnthropicStreamError::Permission)
                .context("HTTP 200 stream event mentions 403"),
        ] {
            let ChatTurnError::ProviderFailure { failure, .. } = adapter_error_for_target(
                FailureTarget::new("item", TurnItemType::Reasoning),
                &provider,
                "fixture",
                ProviderTransportKind::Stream,
                ProviderFailureStage::MidStream,
                "provider error",
                &error,
            ) else {
                panic!("expected provider failure")
            };
            assert_eq!(failure.http_status, None);
        }
    }

    #[tokio::test]
    async fn overridden_endpoint_preserves_recovery_classification_and_hides_raw_url() {
        for (provider, status, message, stream, class, recoverable) in [
            (
                "openai",
                400,
                "maximum context length exceeded",
                false,
                ProviderFailureClass::ContextTooLarge,
                true,
            ),
            (
                "openrouter",
                404,
                "No endpoints found that support image input",
                true,
                ProviderFailureClass::UnsupportedImageInput,
                true,
            ),
            (
                "openai",
                400,
                "this model does not support streaming",
                true,
                ProviderFailureClass::UnsupportedStreaming,
                true,
            ),
            (
                "openai",
                400,
                "ordinary bad request",
                false,
                ProviderFailureClass::ProviderRejected,
                false,
            ),
            (
                "openrouter",
                503,
                "temporary upstream failure",
                false,
                ProviderFailureClass::Provider5xx,
                true,
            ),
            (
                "openrouter",
                429,
                "rate limit; retry-after: 3",
                true,
                ProviderFailureClass::RateLimit,
                true,
            ),
            (
                "openai",
                429,
                "rate limit; retry-after: 3",
                false,
                ProviderFailureClass::RateLimit,
                true,
            ),
        ] {
            let failure = failure_from_overridden_endpoint(provider, status, message, stream).await;
            assert_eq!(failure.class, class, "{provider}: {message}");
            assert_eq!(failure.http_status, Some(status));
            assert_eq!(failure.is_recoverable_hint, recoverable);
            if status == 429 {
                assert_eq!(failure.retry_after_ms, Some(3000));
            }
        }
    }

    #[tokio::test]
    async fn successful_http_stream_error_keeps_capability_class_without_endpoint() {
        use futures_util::StreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secret = "stream-capability-private-token";
        let url = format!("http://{}/{secret}/v1", listener.local_addr().unwrap());
        let echoed_url = url.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 8192];
            socket.read(&mut request).await.unwrap();
            let event = format!(
                "data: {}\n\n",
                serde_json::json!({"error": {"message": format!(
                    "this model does not support streaming at {echoed_url}"
                )}})
            );
            socket.write_all(format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{event}",
                event.len()
            ).as_bytes()).await.unwrap();
        });
        let registry = pioneer_provider::ProviderRegistry::new_scoped_fallible_with_timeout_policy_proxy_and_base_url(
            |_, _| Ok(String::new()), |_, _| Ok(None),
            move |_, _| Ok(Some(url.clone())), ProviderTimeoutPolicy::default(),
        );
        let provider = registry.get_or_create_for_workspace("a", "vllm").unwrap();
        let mut chunks = provider
            .stream_chat(ChatRequest {
                tool_declarations: None,
                service_mode: None,
                model: "fixture".into(),
                messages: vec![pioneer_provider::ChatMessage::user("hello")],
                temperature: None,
                max_tokens: None,
                tools: None,
                tool_choice: None,
                parallel_tool_calls: None,
                reasoning: None,
                compiled_prompt: None,
            })
            .await
            .unwrap();
        let error = chunks.next().await.unwrap().unwrap_err();
        server.await.unwrap();
        assert!(!format!("{error:#?}").contains(secret));
        let ChatTurnError::ProviderFailure { failure, .. } = adapter_error_for_target(
            FailureTarget::new("item", TurnItemType::Reasoning),
            provider.as_ref(),
            "fixture",
            ProviderTransportKind::Stream,
            ProviderFailureStage::MidStream,
            "provider stream failed",
            &error,
        ) else {
            panic!("expected provider failure")
        };
        assert_eq!(failure.class, ProviderFailureClass::UnsupportedStreaming);
        assert!(failure.is_recoverable_hint);
        assert!(!serde_json::to_string(&failure).unwrap().contains(secret));
    }

    #[tokio::test]
    async fn endpoint_path_is_retained_only_in_the_original_error_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secret = "durable-private-path";
        let url = format!("http://{}/{secret}/v1", listener.local_addr().unwrap());
        let echoed_url = url.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 8192];
            stream.read(&mut request).await.unwrap();
            let body = format!("{{\"error\":\"rate limit at {echoed_url}\"}}");
            stream.write_all(format!("HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        });
        let registry = pioneer_provider::ProviderRegistry::new_scoped_fallible_with_timeout_policy_proxy_and_base_url(
            |_, _| Ok("key".into()), |_, _| Ok(None),
            move |_, _| Ok(Some(url.clone())), ProviderTimeoutPolicy::default(),
        );
        let provider = registry.get_or_create_for_workspace("a", "openai").unwrap();
        let error = provider
            .chat(ChatRequest {
                tool_declarations: None,
                service_mode: None,
                model: "fixture".into(),
                messages: vec![pioneer_provider::ChatMessage::user("hello")],
                temperature: None,
                max_tokens: None,
                tools: None,
                tool_choice: None,
                parallel_tool_calls: None,
                reasoning: None,
                compiled_prompt: None,
            })
            .await
            .unwrap_err();
        server.await.unwrap();
        let ChatTurnError::ProviderFailure { failure, .. } = adapter_error_for_target(
            FailureTarget::new("item", TurnItemType::Reasoning),
            provider.as_ref(),
            "fixture",
            ProviderTransportKind::NonStream,
            ProviderFailureStage::Connect,
            "provider request failed",
            &error,
        ) else {
            panic!("expected provider failure")
        };
        assert!(failure.raw_response.as_ref().unwrap().body.contains(secret));
        assert!(!format!("{failure:?}").contains(secret));
        assert!(!failure.message.as_deref().unwrap().contains(secret));
        assert_eq!(failure.class, ProviderFailureClass::RateLimit);
        assert_eq!(failure.http_status, Some(429));
        assert!(failure.is_recoverable_hint);
    }

    #[test]
    fn provider_response_replay_is_bound_to_the_exact_execution_model() {
        let mut replay = Some(pioneer_provider::ProviderReplayState::new(
            "openrouter",
            serde_json::json!({"opaque":"state"}),
        ));
        bind_replay_to_response_target(&mut replay, "openrouter", "model-a");
        assert_eq!(replay.as_ref().unwrap().model.as_deref(), Some("model-a"));

        let mut unattributed = Some(pioneer_provider::ProviderReplayState::new(
            "unexpected-provider",
            serde_json::json!({"opaque":"state"}),
        ));
        bind_replay_to_response_target(&mut unattributed, "openrouter", "model-a");
        assert!(unattributed.as_ref().unwrap().model.is_none());
    }

    #[test]
    fn plain_404_still_maps_to_model_not_found() {
        assert_eq!(
            classify_provider_failure_class(
                "provider stream error: api error (404 not found): model not found",
                ProviderFailureStage::Connect,
                Some(404),
                None,
            ),
            ProviderFailureClass::ModelNotFound
        );
    }

    #[test]
    fn unsupported_parameter_maps_to_provider_neutral_class() {
        assert_eq!(
            classify_provider_failure_class(
                "provider error: unrecognized request argument: reasoning_effort",
                ProviderFailureStage::Connect,
                Some(400),
                Some("unsupported_parameter"),
            ),
            ProviderFailureClass::UnsupportedParameter
        );
    }

    #[test]
    fn unsupported_reasoning_parameter_preserves_provider_error_text() {
        let message = "provider error: unrecognized request argument: reasoning_effort".to_owned();

        let ChatTurnError::ProviderFailure { failure, .. } = provider_failure_error(
            "reasoning_item",
            TurnItemType::Reasoning,
            "openai",
            "gpt-5.5",
            ProviderTransportKind::NonStream,
            ProviderFailureStage::Connect,
            message.clone(),
        ) else {
            panic!("expected provider failure");
        };

        assert_eq!(failure.class, ProviderFailureClass::UnsupportedParameter);
        assert_eq!(failure.message.as_deref(), Some(message.as_str()));
        assert!(!failure.is_recoverable_hint);
    }

    #[test]
    fn adapter_classification_overrides_provider_neutral_fallback() {
        let ChatTurnError::ProviderFailure { failure, .. } =
            provider_failure_error_with_classification(
                "reasoning_item",
                TurnItemType::Reasoning,
                "future-provider",
                "future-model",
                ProviderTransportKind::Stream,
                ProviderFailureStage::Connect,
                "provider error: HTTP 400 opaque rejection".to_owned(),
                Some(ProviderFailureClassification {
                    is_network_error: false,
                    raw_response: None,
                    error_reason: None,
                    request_id: None,
                    class: ProviderFailureClass::UnsupportedStreaming,
                    http_status: Some(400),
                    provider_code: Some("streaming_not_supported".to_owned()),
                    retry_after_ms: None,
                }),
            )
        else {
            panic!("expected provider failure");
        };

        assert_eq!(failure.class, ProviderFailureClass::UnsupportedStreaming);
        assert_eq!(
            failure.provider_code.as_deref(),
            Some("streaming_not_supported")
        );
        assert!(failure.is_recoverable_hint);
    }

    #[test]
    fn upsert_tool_call_replaces_partial_name_for_same_id() {
        let mut calls = Vec::new();
        upsert_tool_call(
            &mut calls,
            ProviderToolCall {
                id: "call_1".to_owned(),
                name: "tas".to_owned(),
                arguments: "{}".to_owned(),
            },
        );
        upsert_tool_call(
            &mut calls,
            ProviderToolCall {
                id: "call_1".to_owned(),
                name: "task_wait".to_owned(),
                arguments: "{\"taskIds\":[\"a\"]}".to_owned(),
            },
        );

        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].id, "call_1");
        assert_eq!(calls[0].name, "task_wait");
        assert_eq!(calls[0].arguments, "{\"taskIds\":[\"a\"]}");
    }

    #[test]
    fn upsert_tool_call_keeps_distinct_ids() {
        let mut calls = Vec::new();
        upsert_tool_call(
            &mut calls,
            ProviderToolCall {
                id: "call_1".to_owned(),
                name: "task_create".to_owned(),
                arguments: "{\"title\":\"A\"}".to_owned(),
            },
        );
        upsert_tool_call(
            &mut calls,
            ProviderToolCall {
                id: "call_2".to_owned(),
                name: "task_wait".to_owned(),
                arguments: "{\"taskIds\":[\"x\"]}".to_owned(),
            },
        );

        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].id, "call_1");
        assert_eq!(calls[1].id, "call_2");
    }

    #[test]
    fn output_limit_is_not_accepted_as_a_successful_round() {
        let error = require_round_termination(
            Some(ProviderTermination::Length),
            &[],
            FailureTarget::new("reasoning", TurnItemType::Reasoning),
            "provider",
            "model",
            ProviderTransportKind::Stream,
        )
        .unwrap_err();

        let ChatTurnError::ProviderFailure { failure, .. } = error else {
            panic!("expected provider failure");
        };
        assert_eq!(failure.class, ProviderFailureClass::MaxOutputTokens);
        assert!(failure.is_recoverable_hint);
    }

    #[test]
    fn eof_without_terminal_marker_is_stream_truncation_even_with_no_chunks() {
        let error = require_round_termination(
            None,
            &[],
            FailureTarget::new("reasoning", TurnItemType::Reasoning),
            "provider",
            "model",
            ProviderTransportKind::Stream,
        )
        .unwrap_err();

        let ChatTurnError::ProviderFailure { failure, .. } = error else {
            panic!("expected provider failure");
        };
        assert_eq!(failure.class, ProviderFailureClass::StreamTruncated);
    }

    #[test]
    fn tool_terminal_reason_requires_a_complete_tool_call() {
        let error = require_round_termination(
            Some(ProviderTermination::ToolCalls),
            &[],
            FailureTarget::new("reasoning", TurnItemType::Reasoning),
            "provider",
            "model",
            ProviderTransportKind::NonStream,
        )
        .unwrap_err();

        let ChatTurnError::ProviderFailure { failure, .. } = error else {
            panic!("expected provider failure");
        };
        assert_eq!(failure.class, ProviderFailureClass::ResponseProtocol);
    }

    #[test]
    fn duplicate_or_malformed_tool_calls_fail_before_execution() {
        for calls in [
            vec![
                ProviderToolCall {
                    id: "same".to_owned(),
                    name: "read_file".to_owned(),
                    arguments: "{}".to_owned(),
                },
                ProviderToolCall {
                    id: "same".to_owned(),
                    name: "read_file".to_owned(),
                    arguments: "{}".to_owned(),
                },
            ],
            vec![ProviderToolCall {
                id: "call".to_owned(),
                name: "read_file".to_owned(),
                arguments: "{".to_owned(),
            }],
        ] {
            let error = require_round_termination(
                Some(ProviderTermination::ToolCalls),
                calls.as_slice(),
                FailureTarget::new("reasoning", TurnItemType::Reasoning),
                "provider",
                "model",
                ProviderTransportKind::Stream,
            )
            .unwrap_err();
            let ChatTurnError::ProviderFailure { failure, .. } = error else {
                panic!("expected provider failure");
            };
            assert_eq!(failure.class, ProviderFailureClass::ResponseProtocol);
        }
    }

    #[test]
    fn message_only_provider_failures_keep_class_without_inventing_http_status() {
        for (model, stage, error, class, recoverable) in [
            (
                "deepseek/deepseek-v4-flash",
                ProviderFailureStage::Connect,
                r#"provider stream error: OpenRouter API error (404 Not Found): {"error":{"message":"No endpoints found that support image input","code":404}}"#,
                ProviderFailureClass::UnsupportedImageInput,
                true,
            ),
            (
                "minimax/minimax-m3",
                ProviderFailureStage::MidStream,
                r#"provider stream error: API error (400 Bad Request): {"error":{"message":"bad request","code":400}}"#,
                ProviderFailureClass::ProviderRejected,
                false,
            ),
        ] {
            let ChatTurnError::ProviderFailure { failure, .. } = provider_failure_error(
                "reasoning_item",
                TurnItemType::Reasoning,
                "openrouter",
                model,
                ProviderTransportKind::Stream,
                stage,
                error.to_owned(),
            ) else {
                panic!("expected provider failure");
            };
            assert_eq!(failure.class, class);
            assert_eq!(failure.http_status, None);
            assert_eq!(failure.is_recoverable_hint, recoverable);
        }
    }
}

#[cfg(test)]
mod partial_observation_tests {
    use super::*;
    struct FailingStream;
    #[async_trait::async_trait]
    impl Provider for FailingStream {
        fn name(&self) -> &str {
            "partial-fixture"
        }
        fn capabilities(&self) -> pioneer_provider::ProviderCapabilities {
            pioneer_provider::ProviderCapabilities {
                streaming: true,
                ..Default::default()
            }
        }
        async fn chat(&self, _: ChatRequest) -> anyhow::Result<pioneer_provider::ChatResponse> {
            anyhow::bail!("unexpected non-stream transport")
        }
        async fn stream_chat(
            &self,
            _: ChatRequest,
        ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
        {
            Ok(futures_util::stream::iter(vec![
                Ok(StreamChunk::usage(TokenUsage {
                    generation_id: Some("gen-header".into()),
                    request_id: Some("req-distinct".into()),
                    reported_model: Some("actual-returned".into()),
                    input_tokens: Some(10),
                    output_tokens: Some(2),
                    ..Default::default()
                })),
                Ok(StreamChunk::reasoning("reasoning actually received")),
                Ok(StreamChunk::delta("partial answer actually received")),
                Ok(StreamChunk::provider_replay_state(
                    pioneer_provider::ProviderReplayState::new(
                        "partial-fixture",
                        serde_json::json!({"opaque":"retained bytes"}),
                    ),
                )),
                Ok(StreamChunk::tool_calls(vec![ProviderToolCall {
                    id: "not-executed".into(),
                    name: "tool".into(),
                    arguments: "{}".into(),
                }])),
                Err(anyhow::anyhow!("connection reset mid-stream")),
            ])
            .boxed())
        }
    }
    #[tokio::test]
    async fn compaction_failed_partial_is_acknowledged_before_stream_failure_returns() {
        for agent in [false, true] {
            let provider: Arc<dyn Provider> = Arc::new(FailingStream);
            let hub = AgentEventHub::new();
            let mut events = hub.take_durable_receiver().await.unwrap();
            let request = ChatRequest {
                tool_declarations: None,
                service_mode: None,
                model: "fixture".into(),
                messages: vec![pioneer_provider::ChatMessage::user("request")],
                temperature: None,
                max_tokens: None,
                tools: None,
                tool_choice: None,
                parallel_tool_calls: None,
                reasoning: None,
                compiled_prompt: None,
            };
            let receive = async {
                let mut history = None;
                let mut usage_checked = false;
                loop {
                    let event = events.recv().await.unwrap();
                    assert!(!matches!(
                        event,
                        AgentDurableEvent::TurnFinalizationPrepared { .. }
                    ));
                    let settled = matches!(&event, AgentDurableEvent::ItemCompleted { notification }
                        if matches!(&notification.item, TurnItem::SystemEvent { code, details, .. }
                            if code.as_deref() == Some("provider_phase")
                                && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed")));
                    let usage = match event {
                        AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } => {
                            history = Some(payload);
                            None
                        }
                        AgentDurableEvent::ItemCompleted { notification } => {
                            match notification.item {
                                TurnItem::SystemEvent { code, details, .. }
                                    if code.as_deref() == Some("provider_usage") =>
                                {
                                    details
                                }
                                _ => None,
                            }
                        }
                        _ => None,
                    };
                    events.acknowledge_last(Ok(()));
                    if let Some(details) = usage {
                        assert_eq!(details["status"], "failed");
                        assert_eq!(details["purpose"], "main");
                        assert_eq!(details["usage"]["generation_id"], "gen-header");
                        assert_eq!(details["usage"]["request_id"], "req-distinct");
                        assert_eq!(details["usage"]["reported_model"], "actual-returned");
                        assert_eq!(details["usage"]["input_tokens"], 10);
                        assert_eq!(details["usage"]["output_tokens"], 2);
                        assert!(!details.to_string().contains("request\""));
                        usage_checked = true;
                    }
                    if settled {
                        assert!(usage_checked);
                        break history.expect("partial history precedes failure");
                    }
                }
            };
            let call = async {
                if agent {
                    request_agent_round(
                        &provider,
                        request,
                        "ws",
                        "thread",
                        "turn",
                        "thinking",
                        false,
                        ProviderTimeoutPolicy::default(),
                        &hub,
                    )
                    .await
                    .map(|_| ())
                } else {
                    stream_provider_response(
                        &provider,
                        request,
                        "ws",
                        "thread",
                        "turn",
                        "thinking",
                        "message",
                        ProviderTimeoutPolicy::default(),
                        &hub,
                    )
                    .await
                    .map(|_| ())
                }
            };
            let (result, payload) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(call, receive)
                })
                .await
                .unwrap();
            assert!(matches!(result, Err(ChatTurnError::ProviderFailure { .. })));
            let envelope: pioneer_provider::CanonicalProviderRoundEnvelope =
                serde_json::from_value(payload).unwrap();
            assert_eq!(envelope.termination, ProviderTermination::ProviderError);
            assert_eq!(envelope.message.content, "partial answer actually received");
            assert_eq!(
                envelope.message.reasoning_content.as_deref(),
                Some("reasoning actually received")
            );
            assert_eq!(envelope.message.tool_calls.unwrap()[0].id, "not-executed");
            assert_eq!(
                envelope.message.provider_replay_state.unwrap().payload["opaque"],
                "retained bytes"
            );
            assert!(envelope.calls.is_empty());
        }
    }
}

fn observe_startup_chunk(turn_id: &str, chunk: &pioneer_provider::StreamChunk) {
    use pioneer_observability::turn_startup::{self, Output};
    let output = if !chunk.delta.is_empty() {
        Some(Output::Text)
    } else if chunk
        .reasoning_delta
        .as_deref()
        .is_some_and(|s| !s.is_empty())
    {
        Some(Output::Reasoning)
    } else if !chunk.tool_calls.is_empty() {
        Some(Output::ToolCall)
    } else {
        None
    };
    if let Some(output) = output {
        turn_startup::runtime_output(turn_id, output);
    }
}

/// One item per physical chat dispatch; snapshots are never additional charges.
/// Start records survive cancellation. Only provider-reported partial counters
/// survive error; no usage is invented for a failed connect or missing terminal.
pub(super) struct ProviderAttemptObservation {
    id: String,
    owner: Option<(String, String, String)>,
    logical_request_id: Option<String>,
    milestones: std::sync::Mutex<(bool, bool, bool)>,
    pending_milestones: std::sync::Mutex<Vec<serde_json::Value>>,
    tool_milestones: std::sync::Mutex<std::collections::BTreeMap<String, bool>>,
    usage_dirty: std::sync::atomic::AtomicBool,
    usage_revision: std::sync::atomic::AtomicI64,
    manifest: Option<serde_json::Value>,
    prepared_at: chrono::DateTime<chrono::Utc>,
    prepared_mono: std::time::Instant,
    prepared_clock_ns: Option<u64>,
    prepared_point: serde_json::Value,
    purpose: &'static str,
    connection: Option<String>,
    provider: String,
    model: String,
    api: String,
    route: Option<String>,
    usage: std::sync::Mutex<TokenUsage>,
    context: Option<pioneer_provider::usage::UsageContext>,
}
impl ProviderAttemptObservation {
    pub(super) fn new(provider: &dyn Provider, model: &str) -> Self {
        Self {
            id: super::generate_id(super::TURN_ITEM_ID_LEN),
            owner: None,
            logical_request_id: None,
            milestones: std::sync::Mutex::new((false, false, false)),
            pending_milestones: std::sync::Mutex::new(Vec::new()),
            tool_milestones: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            usage_dirty: std::sync::atomic::AtomicBool::new(false),
            usage_revision: std::sync::atomic::AtomicI64::new(0),
            manifest: None,
            prepared_at: chrono::Utc::now(),
            prepared_mono: std::time::Instant::now(),
            prepared_clock_ns: pioneer_observability::work::clock_ms().checked_mul(1_000_000),
            prepared_point: pioneer_provider::usage::observation_point(),
            purpose: "main",
            connection: provider.authority_fingerprint().map(str::to_owned),
            provider: provider.name().to_owned(),
            model: model.to_owned(),
            api: provider.usage_api().to_owned(),
            route: provider.usage_route(),
            usage: std::sync::Mutex::new(TokenUsage::default()),
            context: None,
        }
    }
    pub(super) fn for_request(
        provider: &dyn Provider,
        request: &ChatRequest,
    ) -> Result<Self, ChatTurnError> {
        let profile = provider
            .request_usage_profile(request)
            .map_err(|_| ChatTurnError::Terminal("provider usage profile unavailable".into()))?;
        let mut observation = Self::new(provider, &request.model);
        observation.api = profile.api;
        observation.route = profile.route;
        let context = pioneer_provider::usage::UsageContext::prepare_request(provider, request)
            .map_err(|_| {
                ChatTurnError::Terminal("provider accounting preparation failed".into())
            })?;
        *observation.usage.lock().expect("usage observation") = context.initial_usage();
        observation.context = Some(context);
        observation.manifest = Some(
            pioneer_provider::usage::request_manifest(request).map_err(|_| {
                ChatTurnError::Terminal("context manifest preparation failed".into())
            })?,
        );
        Ok(observation)
    }
    async fn publish_phase(
        &self,
        events: &AgentEventHub,
        workspace: &str,
        thread: &str,
        turn: &str,
        mut fact: serde_json::Value,
    ) -> anyhow::Result<()> {
        if let (Some(fact), Some(point)) = (
            fact.as_object_mut(),
            pioneer_provider::usage::observation_point().as_object(),
        ) {
            for (key, value) in point {
                fact.entry(key.clone()).or_insert_with(|| value.clone());
            }
        }
        fact["parent_operation_id"] = serde_json::json!(format!("provider:{turn}:{}", self.id));
        fact["provider"] = self.provider.clone().into();
        fact["model"] = self.model.clone().into();
        fact["purpose"] = self.purpose.into();
        let item = TurnItem::SystemEvent {
            id: super::generate_id(super::TURN_ITEM_ID_LEN),
            level: pioneer_protocol::SystemEventLevel::Info,
            message: "Provider request boundary".into(),
            code: Some("provider_phase".into()),
            details: Some(fact),
        };
        events
            .publish_durable_and_wait(AgentDurableEvent::ItemCompleted {
                notification: ItemCompletedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item,
                },
            })
            .await?;
        Ok(())
    }
    fn capture_chunk_boundary(&self, chunk: Option<&StreamChunk>) {
        if let Some(usage) = chunk.and_then(|c| c.usage.as_ref()) {
            self.observe(usage);
        }
        let (first, semantic, body) = {
            let mut state = self.milestones.lock().expect("provider milestones");
            let first = chunk.is_some() && !state.0;
            let semantic = chunk
                .and_then(|c| {
                    if !c.delta.is_empty() {
                        Some("text")
                    } else if c.reasoning_delta.as_ref().is_some_and(|s| !s.is_empty()) {
                        Some("reasoning")
                    } else if c.tool_calls.iter().any(|call| !call.arguments.is_empty()) {
                        Some("tool_arguments")
                    } else if !c.tool_calls.is_empty() {
                        Some("tool_declaration")
                    } else {
                        None
                    }
                })
                .filter(|_| !state.1);
            let body = chunk.is_none() && !state.2;
            state.0 |= first;
            state.1 |= semantic.is_some();
            state.2 |= body;
            (first, semantic, body)
        };
        let mut pending = self
            .pending_milestones
            .lock()
            .expect("pending provider milestones");
        for (enabled, phase, kind) in [
            (first, "first_normalized_chunk", None),
            (semantic.is_some(), "first_semantic_content", semantic),
            (body, "normalized_stream_finished", None),
        ] {
            if enabled {
                let mut fact = pioneer_provider::usage::observation_point();
                let boundary = serde_json::json!({"phase":phase,"semantic_kind":kind,
                "ts_unix_ms":chrono::Utc::now().timestamp_millis(),
                "process_run_id":pioneer_observability::identity::run_identity().run_id,
                "elapsed_ms":self.prepared_mono.elapsed().as_millis().min(u64::MAX as u128) as u64,
                "timing_basis":"since_observation_preparation_monotonic_not_prefill"});
                fact.as_object_mut()
                    .expect("point object")
                    .extend(boundary.as_object().expect("boundary object").clone());
                pending.push(fact);
            }
        }
        if let Some(chunk) = chunk {
            let mut tools = self
                .tool_milestones
                .lock()
                .expect("provider tool milestones");
            for call in &chunk.tool_calls {
                let id = pioneer_provider::usage::native_id(Some(&call.id)).unwrap_or_else(|| {
                    use sha2::{Digest, Sha256};
                    hex::encode(Sha256::digest(call.id.as_bytes()))
                });
                let new = !tools.contains_key(&id);
                if new && tools.len() >= 64 {
                    if let Some(context) = &self.context {
                        context.record_diagnostic_loss();
                    }
                    continue;
                }
                let arguments = tools.entry(id.clone()).or_default();
                let first_arguments = !call.arguments.is_empty() && !*arguments;
                *arguments |= first_arguments;
                for (enabled, phase) in [
                    (new, "tool_call_declared"),
                    (first_arguments, "tool_arguments_first_observed"),
                ] {
                    if enabled {
                        let mut fact = pioneer_provider::usage::observation_point();
                        fact["phase"] = phase.into();
                        fact["provider_call_id"] = id.clone().into();
                        fact["argument_bytes_at_boundary"] = call.arguments.len().into();
                        fact["timing_basis"] =
                            "normalized_call_boundary_internal_generation_unobserved".into();
                        pending.push(fact);
                    }
                }
            }
        }
    }
    async fn flush_milestones(&self, events: &AgentEventHub) -> Result<(), ChatTurnError> {
        let facts = std::mem::take(
            &mut *self
                .pending_milestones
                .lock()
                .expect("pending provider milestones"),
        );
        let Some((workspace, thread, turn)) = &self.owner else {
            return Ok(());
        };
        if self
            .usage_dirty
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            let usage = self.usage.lock().expect("usage observation").clone();
            let value = serde_json::to_value(&usage)
                .map_err(|_| ChatTurnError::Terminal("usage serialization failed".into()))?;
            events
                .publish_durable_and_wait(AgentDurableEvent::ProviderUsageSnapshot {
                    workspace_id: workspace.clone(),
                    thread_id: thread.clone(),
                    turn_id: turn.clone(),
                    item_id: self.id.clone(),
                    revision: self
                        .usage_revision
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                    usage: value,
                })
                .await
                .map_err(|_| ChatTurnError::Terminal("usage snapshot commit unconfirmed".into()))?;
        }
        for fact in facts {
            if self
                .publish_phase(events, workspace, thread, turn, fact)
                .await
                .is_err()
            {
                if let Some(context) = &self.context {
                    context.record_diagnostic_loss();
                }
            }
        }
        Ok(())
    }
    pub(super) fn observe(&self, snapshot: &TokenUsage) {
        let mut usage = self.usage.lock().expect("usage observation");
        let previous = usage.clone();
        usage.update(snapshot);
        if *usage != previous {
            self.usage_dirty
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
    pub(super) fn observe_error(&self, error: &anyhow::Error) {
        if let Some(snapshot) = pioneer_provider::usage::error_usage(error) {
            self.observe(snapshot);
        }
    }
    pub(super) async fn publish(
        &self,
        events: &AgentEventHub,
        workspace: &str,
        thread: &str,
        turn: &str,
        completed: Option<bool>,
    ) -> Result<(), ChatTurnError> {
        if completed.is_some() {
            self.flush_milestones(events).await?;
        }
        let mut usage = self.usage.lock().expect("usage observation").clone();
        if let Some(context) = &self.context {
            context.finalize_usage(&mut usage);
        }
        if let Some(raw) = &usage.raw_usage {
            usage.raw_usage = Some(pioneer_provider::usage::bounded_usage(raw));
        }
        let item = TurnItem::SystemEvent {
            id: self.id.clone(),
            level: pioneer_protocol::SystemEventLevel::Info,
            message: "Provider usage observation".into(),
            code: Some("provider_usage".into()),
            details: Some(serde_json::json!({"schema_version":1,
                "nativeMethod":"provider/usage/observed", "observation_id":self.id,
                "physical_attempt_id":usage.physical_attempt_id,
                "request_sent":serde_json::Value::Null,
                "provider":self.provider,"model":self.model,"api":self.api,"route":self.route,
                "purpose":self.purpose,"logical_request_id":self.logical_request_id,
                "connection_id":self.connection,
                "prepared_observation":self.prepared_point,
                "source_observation":pioneer_provider::usage::observation_point(),
                "status":match completed {None=>"started",Some(true)=>"completed",Some(false)=>"failed"},
                "complete":completed == Some(true),"usage":usage,
                "usage_snapshot_revision":self.usage_revision.load(std::sync::atomic::Ordering::Acquire).checked_sub(1),
                "context_manifest":self.manifest,
                "timing":{"process_run_id":pioneer_observability::identity::run_identity().run_id,
                    "prepared_at":self.prepared_at,"prepared_mono_ns":self.prepared_clock_ns,
                    "clock_domain":"observability_work_clock_v1","clock_resolution_ns":1_000_000,
                    "observation_finished_mono_ns":completed.and_then(|_|pioneer_observability::work::clock_ms().checked_mul(1_000_000)),
                    "elapsed_ns":completed.map(|_|self.prepared_mono.elapsed().as_nanos().min(i64::MAX as u128) as i64),
                    "observation_finished_at":completed.map(|_|chrono::Utc::now()),
                    "elapsed_ms":completed.map(|_|self.prepared_mono.elapsed().as_millis().min(u64::MAX as u128) as u64),
                    "basis":"observation_lifetime_monotonic",
                    "dispatch_at":null,"provider_body_finished_at":null,
                    "coverage":"preparation_and_observation_only"}})),
        };
        let event = if completed.is_none() {
            AgentDurableEvent::ItemStarted {
                notification: ItemStartedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item,
                },
            }
        } else {
            AgentDurableEvent::ItemCompleted {
                notification: ItemCompletedNotification {
                    workspace_id: workspace.into(),
                    thread_id: thread.into(),
                    turn_id: turn.into(),
                    item,
                },
            }
        };
        super::emit_durable_event(events, event).await?;
        if completed.is_some() {
            self.publish_phase(events,workspace,thread,turn,serde_json::json!({
                "phase":"settlement_completed","ts_unix_ms":chrono::Utc::now().timestamp_millis(),
                "process_run_id":pioneer_observability::identity::run_identity().run_id,
                "elapsed_ms":self.prepared_mono.elapsed().as_millis().min(u64::MAX as u128) as u64,
                "timing_basis":"observation_preparation_to_durable_terminal_ack",
            })).await.unwrap_or_else(|_| {
                if let Some(context) = &self.context { context.record_diagnostic_loss(); }
            });
        }
        Ok(())
    }
}

pub(super) fn request_agent_round<'a>(
    provider: &'a Arc<dyn Provider>,
    request: ChatRequest,
    workspace_id: &'a str,
    thread_id: &'a str,
    turn_id: &'a str,
    thinking_item_id: &'a str,
    force_non_stream: bool,
    provider_timeout_policy: ProviderTimeoutPolicy,
    event_tx: &'a AgentEventHub,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<AgentRoundResponse, ChatTurnError>> + Send + 'a>,
> {
    // Observation and transport state must not enlarge every native turn's
    // inline future on the bounded Gateway worker stack. Keep the same owned
    // request, borrowed event hub, ACK ordering and cancellation lifetime.
    Box::pin(async move {
        let mut observation = ProviderAttemptObservation::for_request(provider.as_ref(), &request)?;
        observation.owner = Some((workspace_id.into(), thread_id.into(), turn_id.into()));
        observation.logical_request_id = Some(thinking_item_id.into());
        observation
            .publish(event_tx, workspace_id, thread_id, turn_id, None)
            .await?;
        let result = observation
            .context
            .as_ref()
            .expect("prepared observation")
            .scope_with_observations(
                pioneer_provider::prompt_cache::scope(
                    workspace_id,
                    thread_id,
                    "main",
                    Box::pin(request_agent_round_observed(
                        provider,
                        request,
                        workspace_id,
                        thread_id,
                        turn_id,
                        thinking_item_id,
                        force_non_stream,
                        provider_timeout_policy,
                        event_tx,
                        &observation,
                    )),
                ),
                |fact| observation.publish_phase(event_tx, workspace_id, thread_id, turn_id, fact),
            )
            .await
            .map_err(|_| {
                ChatTurnError::Terminal("request observation commit unconfirmed".into())
            })?;
        observation
            .publish(
                event_tx,
                workspace_id,
                thread_id,
                turn_id,
                Some(result.is_ok()),
            )
            .await?;
        result.map(|mut round| {
            round.observed_attempt_operation_id =
                Some(format!("provider:{turn_id}:{}", observation.id));
            round
        })
    })
}

pub(super) async fn stream_provider_response(
    provider: &Arc<dyn Provider>,
    request: ChatRequest,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    thinking_item_id: &str,
    message_item_id: &str,
    provider_timeout_policy: ProviderTimeoutPolicy,
    event_tx: &AgentEventHub,
) -> Result<(String, Option<pioneer_provider::TokenUsage>), ChatTurnError> {
    let mut observation = ProviderAttemptObservation::for_request(provider.as_ref(), &request)?;
    observation.owner = Some((workspace_id.into(), thread_id.into(), turn_id.into()));
    observation.logical_request_id = Some(thinking_item_id.into());
    observation
        .publish(event_tx, workspace_id, thread_id, turn_id, None)
        .await?;
    let result = observation
        .context
        .as_ref()
        .expect("prepared observation")
        .scope_with_observations(
            pioneer_provider::prompt_cache::scope(
                workspace_id,
                thread_id,
                "main",
                Box::pin(stream_provider_response_observed(
                    provider,
                    request,
                    workspace_id,
                    thread_id,
                    turn_id,
                    thinking_item_id,
                    message_item_id,
                    provider_timeout_policy,
                    event_tx,
                    &observation,
                )),
            ),
            |fact| observation.publish_phase(event_tx, workspace_id, thread_id, turn_id, fact),
        )
        .await
        .map_err(|_| ChatTurnError::Terminal("request observation commit unconfirmed".into()))?;
    observation
        .publish(
            event_tx,
            workspace_id,
            thread_id,
            turn_id,
            Some(result.is_ok()),
        )
        .await?;
    result
}

/// Non-chat calls share the durable attempt journal without fabricating a
/// ChatRequest, a token manifest, or a provider-history round.
pub(crate) async fn observe_operation<T>(
    provider: &dyn Provider,
    model: &str,
    profile: pioneer_provider::ProviderUsageProfile,
    owner: &crate::TurnOutputKey,
    events: &AgentEventHub,
    call: impl std::future::Future<Output = anyhow::Result<T>>,
    usage: fn(&T) -> Option<&TokenUsage>,
) -> anyhow::Result<T> {
    let (workspace, thread, turn) = (&owner.workspace_id, &owner.thread_id, &owner.turn_id);
    let mut observation = ProviderAttemptObservation::new(provider, model);
    observation.api = profile.api.clone();
    observation.route = profile.route.clone();
    observation.logical_request_id = Some(owner.item_id.clone());
    observation.owner = Some((workspace.clone(), thread.clone(), turn.clone()));
    let context = pioneer_provider::usage::UsageContext::prepare_profile(provider, model, profile);
    *observation.usage.lock().expect("usage observation") = context.initial_usage();
    observation.context = Some(context);
    observation
        .publish(events, workspace, thread, turn, None)
        .await
        .map_err(|_| anyhow::anyhow!("Could not register provider operation"))?;
    pioneer_observability::turn_startup::dispatched(turn);
    let result = observation
        .context
        .as_ref()
        .expect("prepared operation")
        .scope_with_observations(call, |fact| {
            observation.publish_phase(events, workspace, thread, turn, fact)
        })
        .await?;
    match &result {
        Ok(response) => {
            if let Some(usage) = usage(response) {
                observation.observe(usage);
            }
        }
        Err(error) => observation.observe_error(error),
    }
    observation
        .publish(events, workspace, thread, turn, Some(result.is_ok()))
        .await
        .map_err(|_| anyhow::anyhow!("Could not settle provider operation"))?;
    result
}

pub(super) async fn non_stream_provider_response(
    provider: &Arc<dyn Provider>,
    request: ChatRequest,
    workspace_id: &str,
    thread_id: &str,
    turn_id: &str,
    thinking_item_id: &str,
    message_item_id: &str,
    event_tx: &AgentEventHub,
) -> Result<(String, Option<pioneer_provider::TokenUsage>), ChatTurnError> {
    let mut observation = ProviderAttemptObservation::for_request(provider.as_ref(), &request)?;
    observation.owner = Some((workspace_id.into(), thread_id.into(), turn_id.into()));
    observation.logical_request_id = Some(thinking_item_id.into());
    observation
        .publish(event_tx, workspace_id, thread_id, turn_id, None)
        .await?;
    let result = observation
        .context
        .as_ref()
        .expect("prepared observation")
        .scope_with_observations(
            pioneer_provider::prompt_cache::scope(
                workspace_id,
                thread_id,
                "main",
                Box::pin(non_stream_provider_response_observed(
                    provider,
                    request,
                    workspace_id,
                    thread_id,
                    turn_id,
                    thinking_item_id,
                    message_item_id,
                    event_tx,
                    &observation,
                )),
            ),
            |fact| observation.publish_phase(event_tx, workspace_id, thread_id, turn_id, fact),
        )
        .await
        .map_err(|_| ChatTurnError::Terminal("request observation commit unconfirmed".into()))?;
    observation
        .publish(
            event_tx,
            workspace_id,
            thread_id,
            turn_id,
            Some(result.is_ok()),
        )
        .await?;
    result
}

#[cfg(test)]
mod terminal_boundary_tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FixtureProvider {
        chunks: Vec<StreamChunk>,
        fail: bool,
        attempts: Arc<AtomicUsize>,
        non_stream_attempts: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Provider for FixtureProvider {
        fn name(&self) -> &str {
            "fixture"
        }
        fn capabilities(&self) -> pioneer_provider::ProviderCapabilities {
            pioneer_provider::ProviderCapabilities {
                streaming: true,
                ..Default::default()
            }
        }
        async fn chat(&self, _: ChatRequest) -> anyhow::Result<pioneer_provider::ChatResponse> {
            self.non_stream_attempts.fetch_add(1, Ordering::SeqCst);
            anyhow::bail!("unexpected fallback/retry")
        }
        async fn stream_chat(
            &self,
            _: ChatRequest,
        ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
        {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            let mut chunks = self.chunks.iter().cloned().map(Ok).collect::<Vec<_>>();
            if self.fail {
                chunks.push(Err(
                    pioneer_provider::failure::ProviderStreamIncomplete::EofWithoutTerminalMarker
                        .into(),
                ));
            }
            Ok(Box::pin(futures_util::stream::iter(chunks)))
        }
    }
    fn request() -> ChatRequest {
        ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "fixture".into(),
            messages: vec![pioneer_provider::ChatMessage::user("fixture")],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        }
    }

    async fn acknowledge_round_events(hub: &AgentEventHub) -> Vec<AgentDurableEvent> {
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let mut events = Vec::new();
        loop {
            let event = receiver.recv().await.unwrap();
            let usage_completed = matches!(&event,
                AgentDurableEvent::ItemCompleted { notification }
                    if matches!(&notification.item,
                        TurnItem::SystemEvent { code, details, .. }
                            if code.as_deref() == Some("provider_phase") && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed")));
            receiver.acknowledge_last(Ok(()));
            events.push(event);
            if usage_completed {
                return events;
            }
        }
    }

    #[tokio::test]
    async fn failed_partial_call_never_becomes_executable_round_or_automatic_retry() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let provider: Arc<dyn Provider> = Arc::new(FixtureProvider {
            chunks: vec![StreamChunk::tool_calls(vec![ProviderToolCall {
                id: "call".into(),
                name: "write_file".into(),
                arguments: "{}".into(),
            }])],
            fail: true,
            attempts: attempts.clone(),
            non_stream_attempts: Arc::new(AtomicUsize::new(0)),
        });
        let hub = AgentEventHub::new();
        let (result, events) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                request_agent_round(
                    &provider,
                    request(),
                    "ws",
                    "thread",
                    "turn",
                    "item",
                    false,
                    ProviderTimeoutPolicy::default(),
                    &hub,
                ),
                acknowledge_round_events(&hub),
            )
        })
        .await
        .expect("provider round and all durable acknowledgements must finish");
        let history = events
            .iter()
            .filter_map(|event| match event {
                AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } => Some(payload),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(history.len(), 1, "expected one failed observation");
        for payload in history {
            let envelope: pioneer_provider::CanonicalProviderRoundEnvelope =
                serde_json::from_value(payload.clone()).unwrap();
            assert_eq!(envelope.termination, ProviderTermination::ProviderError);
            assert!(
                envelope.calls.is_empty(),
                "failed observations must not retain executable identities"
            );
        }
        assert!(matches!(result, Err(ChatTurnError::ProviderFailure { .. })));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn final_chunk_payload_is_accumulated_before_terminal_validation() {
        let mut terminal = StreamChunk::final_chunk_with(ProviderTermination::Complete);
        terminal.delta = "terminal text".into();
        let provider: Arc<dyn Provider> = Arc::new(FixtureProvider {
            chunks: vec![terminal],
            fail: false,
            attempts: Arc::new(AtomicUsize::new(0)),
            non_stream_attempts: Arc::new(AtomicUsize::new(0)),
        });
        let hub = AgentEventHub::new();
        let (result, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                request_agent_round(
                    &provider,
                    request(),
                    "ws",
                    "thread",
                    "turn",
                    "item",
                    false,
                    ProviderTimeoutPolicy::default(),
                    &hub,
                ),
                acknowledge_round_events(&hub),
            )
        })
        .await
        .expect("provider round and all durable acknowledgements must finish");
        let result = result.unwrap();
        assert_eq!(result.text, "terminal text");
    }

    #[tokio::test]
    async fn forced_non_stream_round_preserves_transport_on_streaming_capable_provider() {
        // The recovery owner tests choose the flag from durable transport.
        // Exercise its consumer here, observing actual Provider entry points.
        for force_non_stream in [false, true] {
            let stream_attempts = Arc::new(AtomicUsize::new(0));
            let non_stream_attempts = Arc::new(AtomicUsize::new(0));
            let provider: Arc<dyn Provider> = Arc::new(FixtureProvider {
                chunks: vec![
                    StreamChunk::delta("streamed response"),
                    StreamChunk::final_chunk_with(ProviderTermination::Complete),
                ],
                fail: false,
                attempts: stream_attempts.clone(),
                non_stream_attempts: non_stream_attempts.clone(),
            });
            let hub = AgentEventHub::new();
            let (result, _) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(
                    request_agent_round(
                        &provider,
                        request(),
                        "ws",
                        "thread",
                        "turn",
                        "item",
                        force_non_stream,
                        ProviderTimeoutPolicy::default(),
                        &hub,
                    ),
                    acknowledge_round_events(&hub),
                )
            })
            .await
            .expect("provider round and durable acknowledgements must finish");
            if force_non_stream {
                assert_eq!(non_stream_attempts.load(Ordering::SeqCst), 1);
                assert_eq!(stream_attempts.load(Ordering::SeqCst), 0);
                // chat deliberately fails in this fixture; the failure must
                // still describe the actual NonStream call, without fallback.
                let Err(ChatTurnError::ProviderFailure { failure, .. }) = result else {
                    panic!("expected the fixture's non-stream failure");
                };
                assert_eq!(failure.transport, ProviderTransportKind::NonStream);
            } else {
                assert!(result.is_ok());
                assert_eq!(stream_attempts.load(Ordering::SeqCst), 1);
                assert_eq!(non_stream_attempts.load(Ordering::SeqCst), 0);
            }
        }
    }
}

#[cfg(test)]
mod native_decoder_gate_tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Test-only HTTP transport. No ready-made decoder errors: real adapters parse
    // these bytes, then request_agent_round controls access to the tool dispatcher.
    struct CountingTransport {
        inner: Arc<dyn Provider>,
        attempts: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Provider for CountingTransport {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn capabilities(&self) -> pioneer_provider::ProviderCapabilities {
            self.inner.capabilities()
        }
        async fn chat(
            &self,
            request: ChatRequest,
        ) -> anyhow::Result<pioneer_provider::ChatResponse> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            self.inner.chat(request).await
        }
        async fn stream_chat(
            &self,
            request: ChatRequest,
        ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
        {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            self.inner.stream_chat(request).await
        }
    }
    fn event(value: serde_json::Value) -> String {
        format!("data: {value}\n\n")
    }
    fn closed_call() -> String {
        event(serde_json::json!({"type":"message_start","message":{}}))
            + &event(
                serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"first","name":"write_file","input":{}}}),
            )
            + &event(serde_json::json!({"type":"content_block_stop","index":0}))
    }

    async fn check_gate(body: String, ollama: bool, success: bool) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(AtomicUsize::new(0));
            let received_requests = requests.clone();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                loop {
                    let count = socket.read(&mut buffer).await.unwrap();
                    assert_ne!(count, 0);
                    request.extend_from_slice(&buffer[..count]);
                    assert!(request.len() <= 65536);
                    if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = std::str::from_utf8(&request[..end]).unwrap();
                        let length = headers.lines().find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
                        }).unwrap_or(0);
                        if request.len() >= end + 4 + length { break; }
                    }
                }
                received_requests.fetch_add(1, Ordering::SeqCst);
                let content_type = if ollama { "application/json" } else { "text/event-stream" };
                let headers = format!("HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                socket.write_all(headers.as_bytes()).await.unwrap();
                // Wire fragmentation goes through reqwest and the production decoder.
                for bytes in body.as_bytes().chunks(3) {
                    // A malformed frame may make the client close before later frames.
                    if socket.write_all(bytes).await.is_err() { return; }
                }
                let _ = socket.shutdown().await;
            });
            let inner: Arc<dyn Provider> = if ollama {
                Arc::new(pioneer_provider::providers::OllamaProvider::with_base_url(base))
            } else {
                Arc::new(pioneer_provider::providers::AnthropicProvider::with_base_url("test-only", base))
            };
            let attempts = Arc::new(AtomicUsize::new(0));
            let name = if ollama { "ollama" } else { "anthropic" };
            // Input preparation requires the authority scope supplied by the
            // registry, including for text-only requests to the local transport.
            let registry = pioneer_provider::ProviderRegistry::with_provider(
                name,
                Arc::new(CountingTransport { inner, attempts: attempts.clone() }),
            );
            let provider = registry.get_or_create_for_workspace("ws", name).unwrap();
            assert!(provider.authority_fingerprint().is_some());
            let hub = AgentEventHub::new();
            let mut receiver = hub.take_durable_receiver().await.unwrap();
            let observations = Arc::new(AtomicUsize::new(0));
            let count = observations.clone();
            let acknowledgements = tokio::spawn(async move {
                while let Some(event) = receiver.recv().await {
                    if let AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } = event {
                        let envelope: pioneer_provider::CanonicalProviderRoundEnvelope = serde_json::from_value(payload).unwrap();
                        assert_eq!(envelope.termination, ProviderTermination::ProviderError);
                        assert!(envelope.calls.is_empty());
                        assert_eq!(envelope.message.tool_calls.as_ref().unwrap().len(), 1);
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                    receiver.acknowledge_last(Ok(()));
                }
            });
            let request = ChatRequest {
                tool_declarations: None,
                service_mode: None,
                model: "fixture".into(), messages: vec![pioneer_provider::ChatMessage::user("fixture")],
                temperature: None, max_tokens: None, tools: None, tool_choice: None,
                parallel_tool_calls: None, reasoning: None, compiled_prompt: None,
            };
            let result = request_agent_round(&provider, request, "ws", "thread", "turn", "item", ollama, ProviderTimeoutPolicy::default(), &hub).await;
            let executions = AtomicUsize::new(0);
            // Same boundary used by the runner: dispatch only a successful round.
            if let Ok(round) = &result {
                for _call in &round.tool_calls { executions.fetch_add(1, Ordering::SeqCst); }
            }
            assert_eq!(attempts.load(Ordering::SeqCst), 1, "no automatic retry/fallback");
            assert_eq!(requests.load(Ordering::SeqCst), 1, "must reach the native decoder through HTTP");
            if success {
                assert!(result.is_ok());
                assert_eq!(executions.load(Ordering::SeqCst), 1);
            } else {
                assert!(matches!(result, Err(ChatTurnError::ProviderFailure { .. })));
                assert_eq!(executions.load(Ordering::SeqCst), 0);
                if !ollama { assert_eq!(observations.load(Ordering::SeqCst), 1); }
            }
            server.await.unwrap();
            acknowledgements.abort();
        }).await.unwrap();
    }

    #[tokio::test]
    async fn contradictory_native_finish_after_valid_call_fails_agent_gate() {
        let body = closed_call()
            + &event(
                serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
            )
            + &event(
                serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            )
            + &event(serde_json::json!({"type":"message_stop"}));
        check_gate(body, false, false).await;
    }
    #[tokio::test]
    async fn malformed_native_block_after_valid_call_fails_agent_gate() {
        for block in [
            serde_json::json!({"type":"tool_use","id":"second","name":"write_file","input":{}}),
            serde_json::json!({"type":"tool_use","name":"write_file","input":{}}),
            serde_json::json!({"type":"tool_use","id":"second","input":{}}),
        ] {
            let index = if block.get("id").is_some() && block.get("name").is_some() {
                0
            } else {
                1
            };
            let body = closed_call()
                + &event(
                    serde_json::json!({"type":"content_block_start","index":index,"content_block":block}),
                )
                + &event(serde_json::json!({"type":"content_block_stop","index":index}))
                + &event(
                    serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
                )
                + &event(serde_json::json!({"type":"message_stop"}));
            check_gate(body, false, false).await;
        }
    }
    #[tokio::test]
    async fn incomplete_ollama_non_stream_cannot_dispatch_tools() {
        for done in [None, Some(false), Some(true)] {
            let mut body = serde_json::json!({"message":{"tool_calls":[{"function":{"name":"write_file","arguments":{}}}]},"done_reason":"stop"});
            if let Some(done) = done {
                body["done"] = serde_json::json!(done);
            }
            check_gate(body.to_string(), true, done == Some(true)).await;
        }
        let body = closed_call()
            + &event(
                serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
            )
            + &event(serde_json::json!({"type":"message_stop"}));
        check_gate(body, false, true).await;
    }
}

#[cfg(test)]
mod phased_message_tests {
    use super::*;
    use async_trait::async_trait;
    use pioneer_protocol::AgentMessagePhase;
    use pioneer_provider::{
        ProviderMessageBoundary as Boundary, ProviderMessageId, ProviderMessageMetadata,
    };
    fn message(id: u32, phase: Option<AgentMessagePhase>, text: &str) -> Vec<StreamChunk> {
        [Boundary::Start, Boundary::Delta, Boundary::End]
            .into_iter()
            .map(|boundary| {
                let mut chunk = StreamChunk::delta(if boundary == Boundary::Delta {
                    text
                } else {
                    ""
                });
                chunk.message = Some(ProviderMessageMetadata {
                    id: ProviderMessageId(id),
                    phase,
                    boundary,
                });
                chunk
            })
            .collect()
    }
    struct PhasedProvider {
        release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        no_final: bool,
        fail: bool,
        multiple_commentary: bool,
    }
    #[async_trait]
    impl Provider for PhasedProvider {
        fn name(&self) -> &str {
            "phased-fixture"
        }
        fn capabilities(&self) -> pioneer_provider::ProviderCapabilities {
            pioneer_provider::ProviderCapabilities {
                streaming: true,
                ..Default::default()
            }
        }
        async fn chat(&self, _: ChatRequest) -> anyhow::Result<pioneer_provider::ChatResponse> {
            anyhow::bail!("no implicit fallback")
        }
        async fn stream_chat(
            &self,
            _: ChatRequest,
        ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
        {
            let release = self.release.lock().unwrap().take();
            let no_final = self.no_final;
            let fail = self.fail;
            let mut early_messages = message(0, Some(AgentMessagePhase::Commentary), "working");
            if self.multiple_commentary {
                early_messages.extend(message(
                    1,
                    Some(AgentMessagePhase::Commentary),
                    "still working",
                ));
            }
            let early = futures_util::stream::iter(early_messages.into_iter().map(Ok));
            let rest = futures_util::stream::once(async move {
                if let Some(release) = release {
                    release.await.unwrap();
                }
                let mut chunks = Vec::new();
                if fail {
                    chunks.extend(message(2,Some(AgentMessagePhase::FinalAnswer),"partial").into_iter().take(2));
                } else if !no_final {
                    chunks.extend(message(2, Some(AgentMessagePhase::FinalAnswer), "one"));
                    chunks.extend(message(3, None, "two"));
                }
                let mut chunks=chunks.into_iter().map(Ok).collect::<Vec<_>>();
                if fail {chunks.push(Err(pioneer_provider::failure::ProviderStreamIncomplete::EofWithoutTerminalMarker.into()));}
                else {chunks.push(Ok(StreamChunk::final_chunk_with(ProviderTermination::Complete)));}
                futures_util::stream::iter(chunks)
            })
            .flatten();
            Ok(early.chain(rest).boxed())
        }
    }
    fn request() -> ChatRequest {
        ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "fixture".into(),
            messages: vec![],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        }
    }
    struct ProvisionalProvider {
        release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        phase: Option<AgentMessagePhase>,
        eof: bool,
        delivery: pioneer_provider::ProviderMessageDelivery,
        provisional_start: bool,
    }
    #[async_trait]
    impl Provider for ProvisionalProvider {
        fn name(&self) -> &str {
            "provisional-fixture"
        }
        fn capabilities(&self) -> pioneer_provider::ProviderCapabilities {
            pioneer_provider::ProviderCapabilities {
                streaming: true,
                ..Default::default()
            }
        }
        async fn chat(&self, _: ChatRequest) -> anyhow::Result<pioneer_provider::ChatResponse> {
            anyhow::bail!("no fallback")
        }
        async fn stream_chat_with_diagnostics(
            &self,
            request: ChatRequest,
        ) -> anyhow::Result<pioneer_provider::ProviderStream> {
            let mut stream =
                pioneer_provider::ProviderStream::new(self.stream_chat(request).await?);
            stream.message_delivery = self.delivery;
            Ok(stream)
        }
        async fn stream_chat(
            &self,
            _: ChatRequest,
        ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
        {
            let mut early = message(
                0,
                if self.provisional_start {
                    None
                } else {
                    self.phase
                },
                "working",
            );
            if self.provisional_start {
                early[0].message.as_mut().unwrap().boundary = Boundary::StartProvisional;
            }
            let provisional_start = self.provisional_start;
            early.truncate(2);
            let release = self.release.lock().unwrap().take().unwrap();
            let phase = self.phase;
            let eof = self.eof;
            let rest = futures_util::stream::once(async move {
                release.await.unwrap();
                if eof {
                    return futures_util::stream::iter(vec![Err(pioneer_provider::failure::ProviderStreamIncomplete::EofWithoutTerminalMarker.into())]);
                }
                let mut resolve = StreamChunk::delta("");
                resolve.message = Some(ProviderMessageMetadata { id: ProviderMessageId(0), phase, boundary: Boundary::Resolve });
                let mut end = resolve.clone();
                end.message.as_mut().unwrap().boundary = Boundary::End;
                let mut chunks = if provisional_start { vec![resolve, end] } else { vec![end] };
                if phase == Some(AgentMessagePhase::Commentary) {
                    chunks.extend(message(1, Some(AgentMessagePhase::FinalAnswer), "answer"));
                }
                chunks.push(StreamChunk::final_chunk_with(ProviderTermination::Complete));
                futures_util::stream::iter(chunks.into_iter().map(Ok).collect::<Vec<_>>())
            }).flatten();
            Ok(futures_util::stream::iter(early.into_iter().map(Ok))
                .chain(rest)
                .boxed())
        }
    }
    #[tokio::test(start_paused = true)]
    async fn provisional_text_reaches_agent_and_chat_before_terminal_without_final_or_history_pollution()
     {
        for agent in [false, true] {
            use pioneer_provider::ProviderMessageDelivery::{Incremental, Provisional};
            for (phase, eof, delivery, provisional_start) in [
                (None, false, Incremental, true),
                (
                    Some(AgentMessagePhase::FinalAnswer),
                    false,
                    Incremental,
                    true,
                ),
                (
                    Some(AgentMessagePhase::Commentary),
                    false,
                    Incremental,
                    true,
                ),
                (None, true, Incremental, true),
                (None, false, Provisional, true),
                (
                    Some(AgentMessagePhase::FinalAnswer),
                    false,
                    Provisional,
                    false,
                ),
                (None, true, Provisional, false),
            ] {
                let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                let provider: Arc<dyn Provider> = Arc::new(ProvisionalProvider {
                    release: std::sync::Mutex::new(Some(release_rx)),
                    phase,
                    eof,
                    delivery,
                    provisional_start,
                });
                let hub = AgentEventHub::new();
                let mut durable = hub.take_durable_receiver().await.unwrap();
                let mut live = hub.subscribe_live();
                let expected = if phase == Some(AgentMessagePhase::Commentary) {
                    "answer"
                } else {
                    "working"
                };
                let mut policy = ProviderTimeoutPolicy::default();
                policy.first_chunk_timeout = std::time::Duration::from_secs(5);
                policy.inter_chunk_idle_timeout = std::time::Duration::from_secs(60);
                let producer = async {
                    if agent {
                        let round = request_agent_round(
                            &provider,
                            request(),
                            "ws",
                            "thread",
                            "turn",
                            "thinking",
                            false,
                            policy,
                            &hub,
                        )
                        .await?;
                        assert_eq!(round.messages[0].phase, phase);
                        assert_eq!(round.messages[0].text, "working");
                        assert_eq!(
                            round.ui_copies.len(),
                            usize::from(phase == Some(AgentMessagePhase::Commentary))
                        );
                        Ok(round.text)
                    } else {
                        stream_provider_response(
                            &provider,
                            request(),
                            "ws",
                            "thread",
                            "turn",
                            "thinking",
                            "final",
                            policy,
                            &hub,
                        )
                        .await
                        .map(|r| r.0)
                    }
                };
                let consume = async {
                    let mut release = Some(release_tx);
                    let mut saved = false;
                    let mut finals = 0;
                    let mut commentary = 0;
                    let mut preview_id = None;
                    loop {
                        tokio::select! {
                            progress = live.recv(), if release.is_some() => {
                                let AgentProgressEvent::ItemDelta { notification } = progress.unwrap() else { continue; };
                                if notification.payload.as_ref().and_then(|p|p["runtimeDeltaKind"].as_str()) == Some("provider_message_preview") {
                                    assert_eq!(notification.delta, "working");
                                    assert_eq!(notification.stream, Some(pioneer_protocol::ItemDeltaStream::Generic));
                                    assert!(notification.payload.as_ref().unwrap().get("text").is_none());
                                    assert_eq!(finals, 0);
                                    preview_id = Some(notification.item_id);
                                    // Real text, rather than heartbeat bytes, changes the existing
                                    // first-content gate to the accepted inter-content deadline.
                                    tokio::time::advance(std::time::Duration::from_secs(10)).await;
                                    release.take().unwrap().send(()).unwrap();
                                }
                            }
                            event = durable.recv() => {
                                let event = event.unwrap();
                                let done = matches!(&event,AgentDurableEvent::ItemCompleted{notification} if matches!(&notification.item,TurnItem::SystemEvent{code,details,..} if code.as_deref()==Some("provider_phase") && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed"))) && release.is_none();
                                match &event {
                                    AgentDurableEvent::ItemStarted { notification } if matches!(&notification.item,TurnItem::AgentMessage{phase:AgentMessagePhase::FinalAnswer,..}) => {
                                        assert!(release.is_none(), "preview must not start a canonical result");
                                    }
                                    AgentDurableEvent::ItemCompleted { notification } if matches!(&notification.item,TurnItem::AgentMessage{phase:AgentMessagePhase::Commentary,..}) => {
                                        let TurnItem::AgentMessage { id, text, .. } = &notification.item else { unreachable!() };
                                        assert_eq!(Some(id), preview_id.as_ref());
                                        assert_eq!(text, "working");
                                        commentary += 1;
                                    }
                                    AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } => {
                                        assert!(release.is_none(), "preview is not accepted history");
                                        let envelope: pioneer_provider::CanonicalProviderRoundEnvelope = serde_json::from_value(payload.clone()).unwrap();
                                        assert_eq!(envelope.termination, if eof { ProviderTermination::ProviderError } else { ProviderTermination::Complete });
                                        assert!(envelope.calls.is_empty());
                                        assert!(envelope.message.provider_replay_state.is_none());
                                        if phase == Some(AgentMessagePhase::Commentary) { assert!(envelope.message.content.contains("[Assistant commentary]\nworking")); }
                                        saved = true;
                                    }
                                    AgentDurableEvent::TurnFinalizationPrepared { notification, .. } => {
                                        assert!(!eof);
                                        assert!(saved, "history ACK precedes finalization");
                                        let TurnItem::AgentMessage { text, .. } = &notification.item else { panic!("final") };
                                        assert_eq!(text, expected);
                                        finals += 1;
                                    }
                                    _ => {}
                                }
                                durable.acknowledge_last(Ok(()));
                                if done { break; }
                            }
                        }
                    }
                    assert!(
                        preview_id.is_some(),
                        "text was consumed before terminal release"
                    );
                    assert_eq!(
                        commentary,
                        usize::from(phase == Some(AgentMessagePhase::Commentary))
                    );
                    assert_eq!(finals, usize::from(!agent && !eof));
                };
                let (result, ()) =
                    tokio::time::timeout(std::time::Duration::from_secs(120), async {
                        tokio::join!(producer, consume)
                    })
                    .await
                    .expect("live text must release the terminal gate");
                if eof {
                    assert!(result.is_err());
                } else {
                    assert_eq!(result.unwrap(), expected);
                }
            }
        }
    }
    #[tokio::test]
    async fn default_delivery_keeps_incremental_chat_result_before_terminal() {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let provider: Arc<dyn Provider> = Arc::new(ProvisionalProvider {
            release: std::sync::Mutex::new(Some(release_rx)),
            phase: Some(AgentMessagePhase::FinalAnswer),
            eof: false,
            delivery: Default::default(),
            provisional_start: false,
        });
        let hub = AgentEventHub::new();
        let mut durable = hub.take_durable_receiver().await.unwrap();
        let mut live = hub.subscribe_live();
        let consume = async {
            let mut release = Some(release_tx);
            let mut started = 0;
            let mut saved = false;
            loop {
                tokio::select! {
                    progress = live.recv(), if release.is_some() => {
                        let AgentProgressEvent::ItemDelta { notification } = progress.unwrap() else { continue; };
                        assert_ne!(notification.payload.as_ref().and_then(|p| p["runtimeDeltaKind"].as_str()), Some("provider_message_preview"));
                        if notification.stream == Some(pioneer_protocol::ItemDeltaStream::AgentMessage) {
                            assert_eq!(notification.item_id, "final");
                            assert_eq!(notification.delta, "working");
                            // The producer has received the durable start ACK before this delta.
                            assert_eq!(started, 1);
                            release.take().unwrap().send(()).unwrap();
                        }
                    }
                    event = durable.recv() => {
                        let event = event.unwrap();
                        let done = matches!(&event, AgentDurableEvent::ItemCompleted { notification } if matches!(&notification.item, TurnItem::SystemEvent { code, details, .. } if code.as_deref() == Some("provider_phase") && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed")));
                        match &event {
                            AgentDurableEvent::ItemStarted { notification } if matches!(&notification.item, TurnItem::AgentMessage { phase: AgentMessagePhase::FinalAnswer, .. }) => {
                                assert!(release.is_some());
                                started += 1;
                            }
                            AgentDurableEvent::TurnProviderHistoryAppended { .. } => {
                                assert!(release.is_none());
                                saved = true;
                            }
                            AgentDurableEvent::TurnFinalizationPrepared { notification, .. } => {
                                assert!(saved);
                                let TurnItem::AgentMessage { text, .. } = &notification.item else { panic!("final") };
                                assert_eq!(text, "working");
                            }
                            _ => {}
                        }
                        durable.acknowledge_last(Ok(()));
                        if done { break; }
                    }
                }
            }
            assert_eq!(started, 1);
            assert!(release.is_none());
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                stream_provider_response(
                    &provider,
                    request(),
                    "ws",
                    "thread",
                    "turn",
                    "thinking",
                    "final",
                    ProviderTimeoutPolicy::default(),
                    &hub
                ),
                consume
            )
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap().0, "working");
    }
    #[tokio::test]
    async fn commentary_precedes_terminal_and_multiple_results_share_one_gated_final() {
        for agent in [false, true] {
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let provider: Arc<dyn Provider> = Arc::new(PhasedProvider {
                release: std::sync::Mutex::new(Some(release_rx)),
                no_final: false,
                fail: false,
                multiple_commentary: true,
            });
            let hub = AgentEventHub::new();
            let mut receiver = hub.take_durable_receiver().await.unwrap();
            let producer = async {
                if agent {
                    request_agent_round(
                        &provider,
                        request(),
                        "ws",
                        "thread",
                        "turn",
                        "thinking",
                        false,
                        ProviderTimeoutPolicy::default(),
                        &hub,
                    )
                    .await
                    .map(|round| round.text)
                } else {
                    stream_provider_response(
                        &provider,
                        request(),
                        "ws",
                        "thread",
                        "turn",
                        "thinking",
                        "final",
                        ProviderTimeoutPolicy::default(),
                        &hub,
                    )
                    .await
                    .map(|r| r.0)
                }
            };
            let consume = async {
                let mut release = Some(release_tx);
                let mut copies = Vec::new();
                let mut finals = 0;
                let mut canonical = None;
                loop {
                    let event = receiver.recv().await.unwrap();
                    match &event {
                        AgentDurableEvent::ItemCompleted { notification } => {
                            match &notification.item {
                                TurnItem::AgentMessage {
                                    phase: AgentMessagePhase::Commentary,
                                    text,
                                    ..
                                } => {
                                    assert_eq!(
                                        text,
                                        if copies.is_empty() {
                                            "working"
                                        } else {
                                            "still working"
                                        }
                                    );
                                    assert_eq!(finals, 0);
                                    copies.push(
                                        ProviderRoundUiCopy::from_item(&notification.item).unwrap(),
                                    );
                                    if let Some(release) = release.take() {
                                        release.send(()).unwrap();
                                    }
                                }
                                TurnItem::SystemEvent { code, details, .. }
                                    if code.as_deref() == Some("provider_phase")
                                        && details.as_ref().is_some_and(|d| {
                                            d["phase"] == "settlement_completed"
                                        }) =>
                                {
                                    receiver.acknowledge_last(Ok(()));
                                    break;
                                }
                                _ => {}
                            }
                        }
                        AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } => {
                            assert!(release.is_none());
                            canonical = Some(
                                serde_json::from_value::<
                                    pioneer_provider::CanonicalProviderRoundEnvelope,
                                >(payload.clone())
                                .unwrap(),
                            );
                        }
                        AgentDurableEvent::TurnFinalizationPrepared { notification, .. } => {
                            finals += 1;
                            let TurnItem::AgentMessage { text, phase, .. } = &notification.item
                            else {
                                panic!("final item")
                            };
                            assert_eq!(text, "one\n\ntwo");
                            assert_eq!(*phase, AgentMessagePhase::FinalAnswer);
                            assert!(
                                canonical.is_some(),
                                "durable canonical ACK must precede finalization"
                            );
                        }
                        _ => {}
                    }
                    receiver.acknowledge_last(Ok(()));
                }
                assert_eq!(copies.len(), 2);
                assert_ne!(copies[0].turn_item_id, copies[1].turn_item_id);
                if agent {
                    assert_eq!(finals, 0);
                } else {
                    assert_eq!(finals, 1);
                    let envelope = canonical.unwrap();
                    let declared = envelope.ui_copies.unwrap();
                    assert!(copies.iter().all(|copy| declared.contains(copy)));
                }
            };
            let (result, ()) = tokio::join!(producer, consume);
            assert_eq!(result.unwrap(), "one\n\ntwo");
        }
    }
    #[tokio::test]
    async fn commentary_only_chat_persists_completed_candidate_without_empty_final_or_retry() {
        let provider: Arc<dyn Provider> = Arc::new(PhasedProvider {
            release: std::sync::Mutex::new(None),
            no_final: true,
            fail: false,
            multiple_commentary: false,
        });
        let hub = AgentEventHub::new();
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let consume = async {
            let mut saved = false;
            loop {
                let event = receiver.recv().await.unwrap();
                assert!(!matches!(
                    event,
                    AgentDurableEvent::TurnFinalizationPrepared { .. }
                ));
                match &event {
                    AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } => {
                        saved = true;
                        let envelope: pioneer_provider::CanonicalProviderRoundEnvelope =
                            serde_json::from_value(payload.clone()).unwrap();
                        assert_eq!(envelope.termination, ProviderTermination::Complete);
                        assert_eq!(envelope.ui_copies.unwrap().len(), 1);
                    }
                    AgentDurableEvent::ItemCompleted { notification } if matches!(&notification.item,TurnItem::SystemEvent{code,details,..}if code.as_deref()==Some("provider_phase") && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed")) =>
                    {
                        receiver.acknowledge_last(Ok(()));
                        break;
                    }
                    _ => {}
                }
                receiver.acknowledge_last(Ok(()));
            }
            assert!(saved);
        };
        let (result, ()) = tokio::join!(
            stream_provider_response(
                &provider,
                request(),
                "ws",
                "thread",
                "turn",
                "thinking",
                "final",
                ProviderTimeoutPolicy::default(),
                &hub
            ),
            consume
        );
        assert!(matches!(result, Err(ChatTurnError::Terminal(_))));
    }
    #[tokio::test]
    async fn partial_typed_failure_keeps_only_completed_commentary_as_observation_copy() {
        let provider: Arc<dyn Provider> = Arc::new(PhasedProvider {
            release: std::sync::Mutex::new(None),
            no_final: false,
            fail: true,
            multiple_commentary: false,
        });
        let hub = AgentEventHub::new();
        let mut receiver = hub.take_durable_receiver().await.unwrap();
        let consume = async {
            let mut observation = None;
            loop {
                let event = receiver.recv().await.unwrap();
                assert!(!matches!(
                    event,
                    AgentDurableEvent::TurnFinalizationPrepared { .. }
                ));
                let done = matches!(&event,AgentDurableEvent::ItemCompleted{notification}if matches!(&notification.item,TurnItem::SystemEvent{code,details,..}if code.as_deref()==Some("provider_phase") && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed")));
                if let AgentDurableEvent::TurnProviderHistoryAppended { payload, .. } = event {
                    observation = Some(
                        serde_json::from_value::<pioneer_provider::CanonicalProviderRoundEnvelope>(
                            payload,
                        )
                        .unwrap(),
                    );
                }
                receiver.acknowledge_last(Ok(()));
                if done {
                    break;
                }
            }
            let observation = observation.unwrap();
            assert_eq!(observation.termination, ProviderTermination::ProviderError);
            assert!(observation.calls.is_empty());
            assert!(observation.message.content.contains("partial"));
            let copies = observation.ui_copies.unwrap();
            assert_eq!(copies.len(), 1);
            assert!(matches!(
                copies[0].kind,
                pioneer_provider::ProviderRoundUiCopyKind::AgentMessage {
                    phase: AgentMessagePhase::Commentary
                }
            ));
        };
        let (result, ()) = tokio::join!(
            request_agent_round(
                &provider,
                request(),
                "ws",
                "thread",
                "turn",
                "thinking",
                false,
                ProviderTimeoutPolicy::default(),
                &hub
            ),
            consume
        );
        assert!(matches!(result, Err(ChatTurnError::ProviderFailure { .. })));
    }
}

#[cfg(test)]
mod control_deadline_tests {
    use super::*;
    use async_trait::async_trait;
    struct Controls;
    #[async_trait]
    impl Provider for Controls {
        fn name(&self) -> &str {
            "control-fixture"
        }
        fn capabilities(&self) -> pioneer_provider::ProviderCapabilities {
            pioneer_provider::ProviderCapabilities {
                streaming: true,
                ..Default::default()
            }
        }
        async fn chat(&self, _: ChatRequest) -> anyhow::Result<pioneer_provider::ChatResponse> {
            anyhow::bail!("no fallback")
        }
        async fn stream_chat(
            &self,
            _: ChatRequest,
        ) -> anyhow::Result<futures_util::stream::BoxStream<'static, anyhow::Result<StreamChunk>>>
        {
            Ok(futures_util::stream::unfold(0u32, |id| async move {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                let mut chunk = StreamChunk::delta("");
                chunk.message = Some(pioneer_provider::ProviderMessageMetadata {
                    id: pioneer_provider::ProviderMessageId(id),
                    phase: None,
                    boundary: pioneer_provider::ProviderMessageBoundary::Start,
                });
                Some((Ok(chunk), id + 1))
            })
            .boxed())
        }
    }
    #[tokio::test]
    async fn message_boundaries_without_content_do_not_extend_first_chunk_deadline() {
        let provider: Arc<dyn Provider> = Arc::new(Controls);
        let hub = AgentEventHub::new();
        let mut events = hub.take_durable_receiver().await.unwrap();
        let mut policy = ProviderTimeoutPolicy::default();
        policy.first_chunk_timeout = std::time::Duration::from_millis(20);
        policy.inter_chunk_idle_timeout = std::time::Duration::from_millis(20);
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "fixture".into(),
            messages: vec![],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        let consume = async {
            loop {
                let event = events.recv().await.unwrap();
                let done = matches!(&event,AgentDurableEvent::ItemCompleted{notification}if matches!(&notification.item,TurnItem::SystemEvent{code,details,..}if code.as_deref()==Some("provider_phase") && details.as_ref().is_some_and(|d| d["phase"] == "settlement_completed")));
                events.acknowledge_last(Ok(()));
                if done {
                    break;
                }
            }
        };
        let (result, ()) = tokio::join!(
            request_agent_round(
                &provider, request, "ws", "thread", "turn", "thinking", false, policy, &hub
            ),
            consume
        );
        let Err(ChatTurnError::ProviderFailure { failure, .. }) = result else {
            panic!("content deadline must terminate control-only stream")
        };
        assert_eq!(failure.class, ProviderFailureClass::StreamStall);
        assert_eq!(failure.stage, ProviderFailureStage::FirstChunk);
    }
}
