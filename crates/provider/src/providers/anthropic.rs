use crate::attachments::{
    PreparedAttachmentSource, PreparedProviderMessages, attachment_bytes,
    ensure_no_unrendered_attachments, prepare_messages_for_provider_async,
};
use crate::failure::ResponseProtocolError;
use crate::tools::stream::IncrementalSseDecoder;
use crate::types::{
    ChatRequest, ChatResponse, InputContentType, InputTypeSupport, ProviderCapabilities,
    ProviderInputCapabilities, ProviderReplayState, ProviderTermination, ProviderTimeoutPolicy,
    ProviderToolCall, Role, StreamChunk, TokenUsage, ToolChoice, ToolDefinition,
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use reqwest::Client;
use serde::{Deserialize, Serialize};

use pioneer_protocol::{ProviderModelCapabilities, ProviderModelInfo, ProviderModelLimits};

fn append_native_string(block: &mut serde_json::Value, key: &str, delta: &str) {
    let mut text = block
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    text.push_str(delta);
    block[key] = serde_json::Value::String(text);
}

pub(crate) const BASE_URL: &str = "https://api.anthropic.com";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u32 = 8192;

pub struct AnthropicProvider {
    replay_authority: String,
    api_key: String,
    base_url: String,
    timeout_policy: ProviderTimeoutPolicy,
    client: Client,
}

// ── Anthropic API request types ─────────────────────────────────────────────

#[derive(Debug, Serialize)]
struct ApiChatRequest {
    model: String,
    messages: Vec<ApiMessage>,
    max_tokens: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    system: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<AnthropicToolDefinition>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<AnthropicToolChoice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_config: Option<AnthropicOutputConfig>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<serde_json::Value>,
    #[serde(flatten)]
    generation: crate::generation::Fields,
}

#[derive(Debug, Serialize)]
struct AnthropicOutputConfig {
    effort: String,
}

#[derive(Debug, Serialize)]
struct ApiMessage {
    role: String,
    content: Vec<ApiMessageContentBlock>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ApiMessageContentBlock {
    Thinking {
        thinking: String,
        signature: String,
    },
    RedactedThinking {
        data: String,
    },
    Text {
        text: String,
    },
    Image {
        source: AnthropicMediaSource,
    },
    Document {
        source: AnthropicMediaSource,
    },
    ToolUse {
        id: String,
        name: String,
        #[serde(deserialize_with = "deserialize_tool_input")]
        input: serde_json::Value,
    },
    ToolResult {
        tool_use_id: String,
        content: ToolResultContent,
        #[serde(skip_serializing_if = "Option::is_none")]
        is_error: Option<bool>,
    },
    /// Complete provider-owned block; v2 replay preserves unknown native fields.
    #[serde(untagged)]
    Native(serde_json::Value),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum ToolResultContent {
    Text(String),
    Blocks(Vec<ApiMessageContentBlock>),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum AnthropicMediaSource {
    Base64 { media_type: String, data: String },
    File { file_id: String },
}

#[derive(Debug, Clone, Serialize)]
struct AnthropicToolDefinition {
    name: String,
    description: String,
    input_schema: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
struct AnthropicToolChoice {
    #[serde(flatten)]
    mode: AnthropicToolChoiceMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    disable_parallel_tool_use: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum AnthropicToolChoiceMode {
    Auto,
    None,
    Any,
    Tool { name: String },
}

// ── Anthropic API response types ────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ApiChatResponse {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_cache_diagnostics")]
    diagnostics: Option<serde_json::Value>,
    content: Vec<ContentBlock>,
    #[serde(default)]
    stop_reason: Option<String>,
    #[serde(default)]
    usage: Option<ApiUsage>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    block_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thinking: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input: Option<serde_json::Value>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

type ApiUsage = crate::usage::AnthropicUsage;

// Native Messages has a different diagnostics union from OpenAI Responses.
// Preserve absence versus explicit null; retain no arbitrary provider strings.
fn deserialize_cache_diagnostics<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error> {
    use serde_json::{Value, json};
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Ok(Some(Value::Null));
    }
    let Some(reason) = value.get("cache_miss_reason") else {
        return Ok(None);
    };
    if reason.is_null() {
        return Ok(Some(json!({"cache_miss_reason":null})));
    }
    let Some(kind) = reason.get("type").and_then(Value::as_str).filter(|kind| {
        matches!(
            *kind,
            "model_changed"
                | "system_changed"
                | "tools_changed"
                | "messages_changed"
                | "previous_message_not_found"
                | "unavailable"
        )
    }) else {
        return Ok(None);
    };
    let mut reason_out = json!({"type":kind});
    if let Some(count) = reason
        .get("cache_missed_input_tokens")
        .and_then(Value::as_u64)
    {
        reason_out["cache_missed_input_tokens"] = json!(count);
    }
    Ok(Some(json!({"cache_miss_reason":reason_out})))
}

fn cache_diagnostic_usage(
    comparison: Option<&crate::prompt_cache::Comparison>,
    diagnostics: Option<&serde_json::Value>,
) -> TokenUsage {
    let mut usage = TokenUsage::default();
    if comparison.is_some() || diagnostics.is_some() {
        let mut metadata = serde_json::json!({"protocol":"anthropic_messages"});
        if let Some(comparison) = comparison {
            metadata["previous_message_id"] = serde_json::json!(comparison.response_id);
            usage.prompt_cache_comparison_response_id = comparison.response_id.clone();
        }
        if let Some(diagnostics) = diagnostics {
            metadata["response"] = diagnostics.clone();
        }
        usage.prompt_cache_diagnostics = Some(metadata);
    }
    usage
}

// ── SSE streaming response types ────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct StreamEvent {
    #[serde(rename = "type")]
    event_type: String,
    #[serde(default)]
    usage: Option<ApiUsage>,
    #[serde(default)]
    message: Option<StreamMessage>,
    /// Content block index for block-level events.
    #[serde(default)]
    index: Option<usize>,
    #[serde(default)]
    delta: Option<StreamDelta>,
    /// Present on `content_block_start` events — carries the block type.
    #[serde(default)]
    content_block: Option<StreamContentBlock>,
    #[serde(default)]
    error: Option<NativeErrorPayload>,
}

#[derive(Debug, Deserialize)]
struct NativeErrorPayload {
    #[serde(default, rename = "type")]
    error_type: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

impl NativeErrorPayload {
    fn outcome(error: Option<&Self>) -> anyhow::Error {
        let error_type = error
            .and_then(|error| error.error_type.as_deref())
            .filter(|kind| !kind.trim().is_empty());
        let has_message = error
            .and_then(|error| error.message.as_deref())
            .is_some_and(|text| !text.trim().is_empty());
        match crate::failure::require_error_payload(true, error_type.is_some() || has_message) {
            Ok(()) => crate::failure::AnthropicStreamError::from_type(error_type).into(),
            Err(error) => error,
        }
    }
}

/// Inspect the typed discriminator before deserializing the success DTO.
/// Serde checks the whole JSON document and skips unrelated fields without a value tree.
fn decode_anthropic_envelope<T: serde::de::DeserializeOwned>(
    data: &[u8],
    sse_event: Option<&str>,
    malformed: &'static str,
) -> Result<T> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(rename = "type")]
        event_type: Option<String>,
        #[serde(borrow)]
        error: Option<&'a serde_json::value::RawValue>,
    }

    if data
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'{')
    {
        return Err(ResponseProtocolError(malformed).into());
    }
    let envelope = serde_json::from_slice::<Envelope<'_>>(data)
        .map_err(|_| ResponseProtocolError(malformed))?;
    let kind = envelope.event_type.as_deref();
    if sse_event.is_some_and(|name| Some(name) != kind) {
        return Err(ResponseProtocolError("Anthropic outer event/type conflict").into());
    }
    if kind == Some("error") {
        let error = match envelope.error {
            Some(raw) if raw.get().starts_with('{') => Some(
                serde_json::from_str(raw.get())
                    .map_err(|_| ResponseProtocolError("invalid Anthropic error payload"))?,
            ),
            Some(_) => return Err(ResponseProtocolError("invalid Anthropic error payload").into()),
            None => None,
        };
        return Err(NativeErrorPayload::outcome(error.as_ref()));
    }
    serde_json::from_slice(data).map_err(|_| ResponseProtocolError(malformed).into())
}

#[derive(Debug, Deserialize)]
struct StreamMessage {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_cache_diagnostics")]
    diagnostics: Option<serde_json::Value>,
    #[serde(default)]
    usage: Option<ApiUsage>,
}

#[derive(Debug, Deserialize)]
struct StreamDelta {
    #[serde(default, rename = "type")]
    delta_type: Option<String>,
    #[serde(default)]
    stop_reason: Option<String>,
    #[serde(default)]
    text: Option<String>,
    /// Present on thinking block deltas.
    #[serde(default)]
    thinking: Option<String>,
    /// Anthropic sends the opaque thinking signature immediately before the
    /// corresponding thinking block stops.
    #[serde(default)]
    signature: Option<String>,
    /// Present on tool use deltas (`input_json_delta`).
    #[serde(default)]
    partial_json: Option<String>,
}

impl StreamDelta {
    fn content_block_type(&self) -> Option<&'static str> {
        match self.delta_type.as_deref() {
            Some("text_delta") => Some("text"),
            Some("input_json_delta") => Some("tool_use"),
            Some("thinking_delta" | "signature_delta") => Some("thinking"),
            _ => None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct StreamContentBlock {
    #[serde(rename = "type")]
    block_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thinking: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data: Option<String>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

// ── List models response types ─────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ModelsListResponse {
    data: Vec<AnthropicModelEntry>,
}

#[derive(Debug, Deserialize)]
struct AnthropicModelEntry {
    id: String,
    #[serde(default)]
    capabilities: Option<serde_json::Value>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    created_at: Option<String>,
    #[serde(default)]
    max_tokens: Option<u64>,
    #[serde(default)]
    max_input_tokens: Option<u64>,
}

// ── Implementation ──────────────────────────────────────────────────────────

impl AnthropicProvider {
    fn build_chat_request(
        request: &ChatRequest,
        system: Option<String>,
        messages: Vec<ApiMessage>,
        stream: bool,
    ) -> Result<ApiChatRequest> {
        Self::build_chat_request_with_catalog(
            request,
            system,
            messages,
            stream,
            crate::catalog::model_catalog().ok().as_deref(),
        )
    }

    fn build_chat_request_with_catalog(
        request: &ChatRequest,
        system: Option<String>,
        messages: Vec<ApiMessage>,
        stream: bool,
        catalog: Option<&crate::catalog::ModelCatalog>,
    ) -> Result<ApiChatRequest> {
        let generation =
            crate::generation::anthropic_fields_with_catalog(catalog, "anthropic", request)?;
        Ok(ApiChatRequest {
            generation,
            cache_control: None,
            model: request.model.clone(),
            messages,
            max_tokens: crate::generation::required_cap_with_catalog(
                catalog,
                "anthropic",
                request,
                DEFAULT_MAX_TOKENS,
            )?,
            temperature: request.temperature,
            system,
            tools: request
                .tools
                .as_ref()
                .map(|tools| Self::convert_tools(tools)),
            tool_choice: Self::convert_tool_choice(
                request.tool_choice.clone(),
                request.parallel_tool_calls,
            ),
            output_config: None,
            stream,
        })
    }

    pub fn new(api_key: impl Into<String>) -> Self {
        Self::with_timeout_policy(api_key, ProviderTimeoutPolicy::default())
    }

    pub fn with_timeout_policy(
        api_key: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        Self::with_base_url_and_timeout_policy(api_key, BASE_URL, timeout_policy)
    }

    pub fn with_base_url(api_key: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self::with_base_url_and_timeout_policy(api_key, base_url, ProviderTimeoutPolicy::default())
    }

    pub fn with_base_url_and_timeout_policy(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        let api_key = api_key.into();
        let base_url = base_url.into().trim_end_matches('/').to_owned();
        Self {
            replay_authority: crate::continuation::replay_authority("anthropic", &[&base_url]),
            api_key,
            base_url,
            timeout_policy,
            client: crate::http::build_client(timeout_policy),
        }
    }

    fn convert_media_source(
        attachment: &crate::attachments::PreparedAttachment,
    ) -> Result<AnthropicMediaSource> {
        match &attachment.source {
            PreparedAttachmentSource::Reference { reference } => Ok(AnthropicMediaSource::File {
                file_id: reference.clone(),
            }),
            _ => Ok(AnthropicMediaSource::Base64 {
                media_type: attachment.mime_type.clone(),
                data: BASE64.encode(attachment_bytes(attachment)?),
            }),
        }
    }

    /// Keep full native blocks alongside the readable response projection.
    fn decode_response(api_response: ApiChatResponse) -> Result<ChatResponse> {
        let termination = api_response
            .stop_reason
            .as_deref()
            .map(ProviderTermination::from_openai_reason)
            .unwrap_or_else(|| ProviderTermination::Unknown("missing_stop_reason".to_owned()));
        let mut normalized = cache_diagnostic_usage(None, api_response.diagnostics.as_ref());
        normalized.update(
            &api_response
                .usage
                .map(|u| u.normalized())
                .unwrap_or_default()
                .with_native_id(api_response.id.as_deref())
                .with_reported_model(api_response.model.as_deref()),
        );
        let mut text_parts = Vec::new();
        let mut thinking_parts = Vec::new();
        let mut tool_calls = Vec::new();
        let mut replay_blocks = Vec::new();

        for block in api_response.content {
            replay_blocks.push(serde_json::to_value(&block)?);
            match block.block_type.as_str() {
                "text" => {
                    if let Some(t) = block.text {
                        text_parts.push(t);
                    }
                }
                "thinking" => {
                    let thinking = block.thinking.or(block.text).unwrap_or_default();
                    if !thinking.is_empty() {
                        thinking_parts.push(thinking.clone());
                    }
                }
                "redacted_thinking" => {}
                "tool_use" => {
                    tool_calls.push(
                        decode_response_tool_use(block)
                            .map_err(|error| crate::usage::with_error_usage(error, &normalized))?,
                    );
                }
                _ => {}
            }
        }

        let text = text_parts.join("");
        let reasoning_content = if thinking_parts.is_empty() {
            None
        } else {
            Some(thinking_parts.join(""))
        };
        let provider_replay_state = if replay_blocks.is_empty() {
            None
        } else {
            Some(ProviderReplayState::new(
                "anthropic",
                serde_json::json!({ "schema_version": 2, "blocks": replay_blocks }),
            ))
        };

        if text.is_empty()
            && tool_calls.is_empty()
            && reasoning_content.as_deref().unwrap_or_default().is_empty()
        {
            return Err(anyhow!("no response from Anthropic"));
        }

        Ok(ChatResponse {
            messages: Vec::new(),
            text,
            usage: Some(normalized),
            termination,
            reasoning_content,
            tool_calls,
            provider_replay_state,
        })
    }
    /// Extract system messages and render the remaining native history.
    fn build_native_request(
        &self,
        request: &ChatRequest,
        prepared: &PreparedProviderMessages,
        stream: bool,
        comparison: Option<&crate::prompt_cache::Comparison>,
    ) -> Result<serde_json::Value> {
        let (system, messages) = Self::prepare_messages(prepared)?;
        let mut body = Self::build_chat_request(request, system, messages, stream)?;
        body.cache_control = crate::usage::anthropic_cache_control(&self.base_url, &request.model);
        let mut body = serde_json::to_value(body)?;
        let states: Vec<_> = prepared
            .messages
            .iter()
            .filter_map(|message| message.provider_replay_state.clone())
            .collect();
        crate::continuation::stabilize_anthropic_prefix(
            &mut body,
            &states,
            &request.model,
            &self.replay_authority,
        )?;
        // Parallel tool results are merged into one native user message, and
        // native system updates add wire messages. Canonical indices therefore
        // cannot serve as positions in the signed native prefix.
        let mut search_from = 0;
        let positions: Vec<_> = states
            .into_iter()
            .map(|state| {
                let index = body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .enumerate()
                    .skip(search_from)
                    .find(|(_, message)| {
                        message["role"] == "assistant"
                            && message["content"] == state.payload["blocks"]
                    })
                    .map(|(index, _)| index)
                    .unwrap_or(search_from);
                search_from = index + 1;
                (index, state)
            })
            .collect();
        crate::continuation::validate_prefix(
            &body,
            positions.into_iter(),
            &request.model,
            &self.replay_authority,
        )?;
        if let Some(comparison) = comparison {
            body["diagnostics"] = serde_json::json!({"previous_message_id":comparison.response_id});
        }
        Ok(body)
    }

    /// Decode the successful JSON envelope and commit its diagnostic baseline
    /// only after native replay has been bound to the actual sent prefix.
    fn finish_native_response(
        &self,
        api_response: ApiChatResponse,
        requested_model: &str,
        prefix_body: &serde_json::Value,
        comparison: Option<&crate::prompt_cache::Comparison>,
        native_request_id: Option<&str>,
    ) -> Result<ChatResponse> {
        let diagnostics = api_response.diagnostics.clone();
        let record_request_usage = |usage: &mut crate::TokenUsage| {
            // Retain request opt-in state even if the server omits diagnostics.
            usage.update(&cache_diagnostic_usage(comparison, diagnostics.as_ref()));
            usage.request_id = crate::usage::native_id(native_request_id);
        };
        let mut response = Self::parse_response(api_response).map_err(|error| {
            let mut observed = crate::usage::error_usage(&error)
                .cloned()
                .unwrap_or_default();
            record_request_usage(&mut observed);
            crate::usage::with_error_usage(error, &observed)
        })?;
        record_request_usage(response.usage.get_or_insert_with(Default::default));
        if let Some(state) = response.provider_replay_state.as_mut() {
            crate::continuation::bind_prefix(
                state,
                requested_model,
                &self.replay_authority,
                prefix_body,
            )?;
        }
        if let Some(comparison) = comparison {
            comparison.completed(&serde_json::json!({"id":response.usage.as_ref().and_then(|u| u.generation_id.as_ref())}));
        }
        Ok(response)
    }

    fn cache_comparison(&self) -> Option<crate::prompt_cache::Comparison> {
        if self.base_url != BASE_URL {
            return None;
        }
        // Replay authority intentionally survives credential rotation. Diagnostic
        // fingerprints belong to the current connection/account instead.
        let authority = crate::attachments::runtime::current_authority_fingerprint()
            .unwrap_or_else(|_| {
                crate::continuation::replay_authority(
                    "anthropic-diagnostics",
                    &[&self.base_url, &self.api_key],
                )
            });
        let authority = crate::continuation::replay_authority(
            "anthropic-diagnostics",
            &[&authority, &self.base_url],
        );
        crate::prompt_cache::Comparison::begin(&authority)
    }

    fn prepare_messages(
        prepared: &PreparedProviderMessages,
    ) -> Result<(Option<String>, Vec<ApiMessage>)> {
        let system_parts: Vec<&str> = prepared
            .messages
            .iter()
            .filter(|m| m.role == Role::System)
            .map(|m| m.content.as_str())
            .collect();

        let system = if system_parts.is_empty() {
            None
        } else {
            Some(system_parts.join("\n\n"))
        };

        let mut api_messages: Vec<ApiMessage> = Vec::new();
        let mut previous_tool = false;
        for (message_index, m) in prepared.messages.iter().enumerate() {
            if m.role == Role::System {
                continue;
            }

            let role = match m.role {
                Role::User => "user",
                Role::Assistant => "assistant",
                Role::Tool => "user",
                Role::System => unreachable!(),
            };

            let mut content = Vec::new();

            match m.role {
                Role::Tool => {
                    let tool_use_id = m
                        .tool_call_id
                        .clone()
                        .or_else(|| m.name.clone())
                        .unwrap_or_else(|| "tool".to_owned());
                    content.push(ApiMessageContentBlock::ToolResult {
                        tool_use_id,
                        content: ToolResultContent::Text(m.content.clone()),
                        is_error: None,
                    });
                }
                _ => {
                    if m.role == Role::Assistant
                        && let Some(state) = m.provider_replay_state.as_ref()
                    {
                        let payload = state.payload_for("anthropic").ok_or_else(|| {
                            anyhow!(
                                "provider replay state `{}` cannot be rendered by `anthropic`",
                                state.provider
                            )
                        })?;
                        if payload
                            .get("schema_version")
                            .is_some_and(|version| version != 1 && version != 2)
                        {
                            return Err(anyhow!("unsupported anthropic replay schema version"));
                        }
                        let blocks = payload
                            .get("blocks")
                            .cloned()
                            .ok_or_else(|| anyhow!("anthropic replay state is missing `blocks`"))?;
                        // Native v2 blocks keep their original fields, but tool input
                        // must satisfy the same object contract as ordinary/legacy calls.
                        let native_blocks = blocks
                            .as_array()
                            .ok_or_else(|| anyhow!("invalid anthropic replay blocks"))?;
                        for block in native_blocks {
                            if block.get("type").and_then(serde_json::Value::as_str)
                                == Some("tool_use")
                            {
                                require_tool_input(block.get("input").cloned().ok_or_else(
                                    || anyhow!("Anthropic tool_use input must be a JSON object"),
                                )?)?;
                            }
                        }
                        if payload
                            .get("schema_version")
                            .and_then(serde_json::Value::as_u64)
                            == Some(2)
                        {
                            content.extend(
                                native_blocks
                                    .iter()
                                    .cloned()
                                    .map(ApiMessageContentBlock::Native),
                            );
                            api_messages.push(ApiMessage {
                                role: role.to_owned(),
                                content,
                            });
                            previous_tool = false;
                            continue;
                        }
                        content.extend(
                            serde_json::from_value::<Vec<ApiMessageContentBlock>>(blocks).map_err(
                                |error| anyhow!("invalid anthropic replay state: {error}"),
                            )?,
                        );
                    }

                    if !m.content.is_empty() {
                        content.push(ApiMessageContentBlock::Text {
                            text: m.content.clone(),
                        });
                    }

                    if let Some(tool_calls) = m.tool_calls.as_ref() {
                        for call in tool_calls {
                            content.push(ApiMessageContentBlock::ToolUse {
                                id: call.id.clone(),
                                name: call.name.clone(),
                                input: parse_tool_input(call.arguments.as_str())?,
                            });
                        }
                    }
                }
            }

            let attachments = prepared
                .attachments_for_message(message_index)
                .collect::<Vec<_>>();
            let mut media = Vec::new();
            for attachment in attachments {
                match attachment.kind {
                    InputContentType::Image => {
                        media.push(ApiMessageContentBlock::Image {
                            source: Self::convert_media_source(attachment)?,
                        });
                    }
                    InputContentType::File => {
                        media.push(ApiMessageContentBlock::Document {
                            source: Self::convert_media_source(attachment)?,
                        });
                    }
                    _ => {
                        return Err(anyhow!(
                            "provider `anthropic` does not support {:?} attachments in messages API",
                            attachment.kind
                        ));
                    }
                }
            }

            if m.role == Role::Tool {
                if !media.is_empty() {
                    let mut blocks = Vec::new();
                    if !m.content.is_empty() {
                        blocks.push(ApiMessageContentBlock::Text {
                            text: m.content.clone(),
                        });
                    }
                    blocks.extend(media);
                    if let ApiMessageContentBlock::ToolResult { content, .. } = &mut content[0] {
                        *content = ToolResultContent::Blocks(blocks);
                    }
                }
                // A parallel round's results form one immediately following
                // user turn; media remains owned by its tool_use_id.
                if previous_tool {
                    api_messages
                        .last_mut()
                        .expect("previous tool turn")
                        .content
                        .extend(content);
                    continue;
                }
            } else {
                content.extend(media);
            }
            previous_tool = m.role == Role::Tool;
            api_messages.push(ApiMessage {
                role: role.to_owned(),
                content,
            });
        }

        Ok((system, api_messages))
    }

    fn convert_tools(tools: &[ToolDefinition]) -> Vec<AnthropicToolDefinition> {
        tools
            .iter()
            .map(|tool| AnthropicToolDefinition {
                name: tool.name.clone(),
                description: tool.description.clone(),
                input_schema: tool.parameters.clone(),
            })
            .collect()
    }

    fn convert_tool_choice(
        choice: Option<ToolChoice>,
        parallel: Option<bool>,
    ) -> Option<AnthropicToolChoice> {
        if choice.is_none() && parallel.is_none() {
            return None;
        }
        let mode = match choice.unwrap_or(ToolChoice::Auto) {
            ToolChoice::Auto => AnthropicToolChoiceMode::Auto,
            ToolChoice::None => AnthropicToolChoiceMode::None,
            ToolChoice::Required => AnthropicToolChoiceMode::Any,
            ToolChoice::Tool { name } => AnthropicToolChoiceMode::Tool { name },
        };
        Some(AnthropicToolChoice {
            mode,
            disable_parallel_tool_use: parallel.map(|enabled| !enabled),
        })
    }

    fn messages_url(&self) -> String {
        format!("{}/v1/messages", self.base_url)
    }

    fn models_url(&self) -> String {
        format!("{}/v1/models", self.base_url)
    }

    fn parse_response(api_response: ApiChatResponse) -> Result<ChatResponse> {
        Self::decode_response(api_response)
    }

    async fn api_error(response: reqwest::Response) -> anyhow::Error {
        crate::http::provider_api_error(response, "Anthropic").await
    }
}

fn decode_response_tool_use(block: ContentBlock) -> Result<ProviderToolCall> {
    let nonempty_identity = |value: &String| !value.trim().is_empty();
    let id = block
        .id
        .filter(nonempty_identity)
        .ok_or(ResponseProtocolError(
            "Anthropic tool_use is missing a non-empty id",
        ))?;
    let name = block
        .name
        .filter(nonempty_identity)
        .ok_or(ResponseProtocolError(
            "Anthropic tool_use is missing a non-empty name",
        ))?;
    let input = block
        .input
        .filter(serde_json::Value::is_object)
        .ok_or(ResponseProtocolError(
            "Anthropic tool_use input must be a JSON object",
        ))?;
    let arguments = serde_json::to_string(&input)
        .map_err(|_| ResponseProtocolError("could not serialize Anthropic tool_use input"))?;
    Ok(ProviderToolCall {
        id,
        name,
        arguments,
    })
}

// ToolUseBlockParam/ToolUseBlock.input is an object. Do not expose argument
// contents or serde diagnostics in errors from this protocol boundary.
fn require_tool_input(input: serde_json::Value) -> Result<serde_json::Value> {
    if !input.is_object() {
        return Err(anyhow!("Anthropic tool_use input must be a JSON object"));
    }
    Ok(input)
}

fn parse_tool_input(raw: &str) -> Result<serde_json::Value> {
    let input = serde_json::from_str(raw)
        .map_err(|_| anyhow!("Anthropic tool_use input must be valid JSON containing an object"))?;
    require_tool_input(input)
}

// Replay blocks also enter the outgoing builder through deserialization.
fn deserialize_tool_input<'de, D>(
    deserializer: D,
) -> std::result::Result<serde_json::Value, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let input = serde_json::Value::deserialize(deserializer)?;
    require_tool_input(input).map_err(serde::de::Error::custom)
}

#[derive(Debug)]
struct PendingToolUse {
    id: String,
    name: String,
    arguments: String,
    has_partial_json: bool,
}

impl PendingToolUse {
    fn finalize(self) -> Result<ProviderToolCall> {
        // Validate only the completed argument buffer, never partial_json fragments.
        let value = parse_tool_input(self.arguments.as_str()).map_err(|_| {
            ResponseProtocolError(
                "Anthropic tool_use input must be valid JSON containing an object",
            )
        })?;
        let arguments = serde_json::to_string(&value)
            .map_err(|_| ResponseProtocolError("could not serialize Anthropic tool_use input"))?;

        Ok(ProviderToolCall {
            id: self.id,
            name: self.name,
            arguments,
        })
    }
}

struct StreamReplayContext {
    model: String,
    authority: String,
    prefix_body: serde_json::Value,
}

// The same decoder is used by HTTP transport and in-memory regression fixtures.
impl AnthropicProvider {
    #[cfg(test)]
    pub(super) fn decode_stream(
        byte_stream: BoxStream<'static, Result<bytes::Bytes>>,
    ) -> BoxStream<'static, Result<StreamChunk>> {
        Self::decode_stream_with_replay(byte_stream, None, None, None)
    }

    fn decode_stream_with_replay(
        byte_stream: BoxStream<'static, Result<bytes::Bytes>>,
        replay_context: Option<StreamReplayContext>,
        native_request_id: Option<String>,
        comparison: Option<crate::prompt_cache::Comparison>,
    ) -> BoxStream<'static, Result<StreamChunk>> {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<StreamChunk>>(64);

        tokio::spawn(async move {
            if native_request_id.is_some()
                && tx
                    .send(Ok(StreamChunk::usage(
                        TokenUsage::default().with_request_id(native_request_id.as_deref()),
                    )))
                    .await
                    .is_err()
            {
                return;
            }
            use std::collections::{BTreeMap, HashMap, HashSet};

            let mut decoder = IncrementalSseDecoder::default();
            let mut termination = None;
            let mut native_terminal_reason: Option<String> = None;
            // Ordinary Messages profile: no opt-in server-side fallback phases.
            let mut message_delta_started = false;
            let mut used_blocks = HashSet::new();
            let mut block_types = HashMap::new();
            let mut message_started = false;
            let mut native_message_id = None;
            let mut active_blocks = HashSet::new();
            let mut thinking_blocks = HashSet::new();
            let mut replay_blocks: BTreeMap<usize, serde_json::Value> = BTreeMap::new();
            let mut pending_tool_uses: BTreeMap<usize, PendingToolUse> = BTreeMap::new();

            tokio::pin!(byte_stream);

            while let Some(result) = tokio::select! {
                biased;
                _ = tx.closed() => return,
                result = byte_stream.next() => result,
            } {
                let bytes = match result {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        if tx.send(Err(anyhow!(e))).await.is_err() {
                            return;
                        }
                        return;
                    }
                };

                let lines = match decoder.push(bytes.as_ref()) {
                    Ok(lines) => lines,
                    Err(error) => {
                        if tx.send(Err(error)).await.is_err() {
                            return;
                        }
                        return;
                    }
                };
                for frame in lines {
                    let data = frame.data.as_str();

                    match decode_anthropic_envelope::<StreamEvent>(
                        data.as_bytes(),
                        frame.event.as_deref(),
                        "malformed Anthropic SSE frame",
                    ) {
                        Ok(event) => {
                            if event.event_type == "ping" {
                                // Only the documented control envelope can be skipped.
                                #[derive(Deserialize)]
                                #[serde(deny_unknown_fields)]
                                struct Ping {
                                    #[serde(rename = "type")]
                                    _kind: String,
                                }
                                if serde_json::from_str::<Ping>(data).is_err() {
                                    let _ = tx
                                        .send(Err(
                                            ResponseProtocolError("invalid Anthropic ping").into()
                                        ))
                                        .await;
                                    return;
                                }
                                continue;
                            }
                            if !matches!(
                                event.event_type.as_str(),
                                "message_start"
                                    | "message_delta"
                                    | "message_stop"
                                    | "content_block_start"
                                    | "content_block_delta"
                                    | "content_block_stop"
                            ) {
                                // Anthropic reserves future event types. Accept opaque
                                // extensions, but never drop fields used by Messages.
                                if event.index.is_some()
                                    || event.message.is_some()
                                    || event.delta.is_some()
                                    || event.content_block.is_some()
                                    || event.usage.is_some()
                                    || event.error.is_some()
                                {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "unsupported Anthropic event with semantic payload",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }
                                continue;
                            }
                            if event.event_type == "message_start" {
                                if message_started {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "duplicate Anthropic message_start",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }
                                message_started = true;
                            }
                            if let Some(message) = event
                                .message
                                .as_ref()
                                .filter(|_| event.event_type == "message_start")
                            {
                                native_message_id = crate::usage::native_id(message.id.as_deref());
                                let mut usage = cache_diagnostic_usage(
                                    comparison.as_ref(),
                                    message.diagnostics.as_ref(),
                                );
                                usage.update(
                                    &TokenUsage::default()
                                        .with_native_id(message.id.as_deref())
                                        .with_reported_model(message.model.as_deref()),
                                );
                                if tx.send(Ok(StreamChunk::usage(usage))).await.is_err() {
                                    return;
                                }
                            }
                            if matches!(
                                event.event_type.as_str(),
                                "content_block_start"
                                    | "content_block_delta"
                                    | "content_block_stop"
                            ) {
                                let Some(index) = event.index else {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic block event is missing its index",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                };
                                let valid = message_started
                                    && !message_delta_started
                                    && match event.event_type.as_str() {
                                        "content_block_start" => {
                                            used_blocks.insert(index) && active_blocks.insert(index)
                                        }
                                        "content_block_stop" => active_blocks.remove(&index),
                                        _ => active_blocks.contains(&index),
                                    };
                                if !valid {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "invalid Anthropic content block lifecycle",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }
                            }
                            if event.event_type == "content_block_start" {
                                let Some(block) = event.content_block.as_ref() else {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic block start is missing its payload",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                };
                                if block.block_type == "tool_use"
                                    && (block.id.as_deref().is_none_or(|id| id.trim().is_empty())
                                        || block
                                            .name
                                            .as_deref()
                                            .is_none_or(|name| name.trim().is_empty())
                                        || block
                                            .input
                                            .as_ref()
                                            .is_none_or(|input| !input.is_object()))
                                {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "incomplete Anthropic tool block identity or input",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }
                                block_types.insert(event.index.unwrap(), block.block_type.clone());
                            }
                            if event.event_type == "content_block_delta" {
                                let Some(delta) = event.delta.as_ref() else {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic block delta is missing its payload",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                };
                                let block_type =
                                    block_types.get(&event.index.unwrap()).map(String::as_str);
                                let Some(delta_type) = delta.delta_type.as_deref() else {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic block delta is missing its type",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                };
                                let expected = delta.content_block_type();
                                if !matches!(
                                    block_type,
                                    Some("text" | "tool_use" | "thinking" | "redacted_thinking")
                                ) {
                                    continue;
                                }
                                let matches_fields = delta.text.is_some()
                                    == (delta_type == "text_delta")
                                    && delta.partial_json.is_some()
                                        == (delta_type == "input_json_delta")
                                    && delta.thinking.is_some() == (delta_type == "thinking_delta")
                                    && delta.signature.is_some()
                                        == (delta_type == "signature_delta")
                                    && delta.stop_reason.is_none();
                                if !matches_fields || (expected.is_some() && expected != block_type)
                                {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic block delta has incompatible type or payload",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }
                                if expected.is_none() {
                                    continue;
                                }
                            }
                            if event.event_type == "message_delta" {
                                let Some(delta) = event
                                    .delta
                                    .as_ref()
                                    .filter(|_| message_started && active_blocks.is_empty())
                                else {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "invalid Anthropic message delta phase",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                };
                                if delta.content_block_type().is_some()
                                    || event.index.is_some()
                                    || event.content_block.is_some()
                                    || delta.text.is_some()
                                    || delta.thinking.is_some()
                                    || delta.signature.is_some()
                                    || delta.partial_json.is_some()
                                {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic message delta contains content block data",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }
                                message_delta_started = true;
                            }
                            for usage in event
                                .message
                                .as_ref()
                                .and_then(|m| m.usage.as_ref())
                                .into_iter()
                                .chain(event.usage.as_ref())
                            {
                                if tx
                                    .send(Ok(StreamChunk::usage(usage.normalized())))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            if event.event_type == "message_stop" {
                                if !message_started
                                    || !message_delta_started
                                    || !active_blocks.is_empty()
                                {
                                    let _ = tx
                                        .send(Err(ResponseProtocolError(
                                            "Anthropic message_stop arrived before message phases and content blocks completed",
                                        )
                                        .into()))
                                        .await;
                                    return;
                                }

                                let remaining_calls = std::mem::take(&mut pending_tool_uses)
                                    .into_iter()
                                    .map(|(index, call)| {
                                        let call = call.finalize()?;
                                        if let Some(block) = replay_blocks.get_mut(&index) {
                                            block["input"] = parse_tool_input(&call.arguments)?;
                                        }
                                        Ok(call)
                                    })
                                    .collect::<Result<Vec<_>>>();
                                let remaining_calls = match remaining_calls {
                                    Ok(calls) => calls,
                                    Err(error) => {
                                        if tx.send(Err(error)).await.is_err() {
                                            return;
                                        }
                                        return;
                                    }
                                };
                                if !remaining_calls.is_empty() {
                                    if tx
                                        .send(Ok(StreamChunk::tool_calls(remaining_calls)))
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                if !replay_blocks.is_empty() {
                                    let blocks = replay_blocks.into_values().collect::<Vec<_>>();
                                    let mut state = ProviderReplayState::new(
                                        "anthropic",
                                        serde_json::json!({ "schema_version": 2, "blocks": blocks }),
                                    );
                                    // Decoder-only fixtures have no request prefix authority.
                                    // HTTP always supplies the exact body and adapter instance.
                                    if let Some(context) = &replay_context {
                                        if let Err(error) = crate::continuation::bind_prefix(
                                            &mut state,
                                            &context.model,
                                            &context.authority,
                                            &context.prefix_body,
                                        ) {
                                            let _ = tx.send(Err(error)).await;
                                            return;
                                        }
                                    }
                                    if tx
                                        .send(Ok(StreamChunk::provider_replay_state(state)))
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                if let Some(comparison) = &comparison {
                                    comparison
                                        .completed(&serde_json::json!({"id":native_message_id}));
                                }
                                if tx
                                    .send(Ok(StreamChunk::final_chunk_with(
                                        termination.take().unwrap_or_else(|| {
                                            ProviderTermination::Unknown(
                                                "missing_stop_reason".to_owned(),
                                            )
                                        }),
                                    )))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                                return;
                            }

                            if event.event_type == "message_delta" {
                                if let Some(reason) =
                                    event.delta.and_then(|delta| delta.stop_reason)
                                {
                                    if native_terminal_reason
                                        .as_deref()
                                        .is_some_and(|previous| previous != reason)
                                    {
                                        let _ = tx
                                            .send(Err(ResponseProtocolError(
                                                "contradictory Anthropic stop reason",
                                            )
                                            .into()))
                                            .await;
                                        return;
                                    }
                                    native_terminal_reason = Some(reason.clone());
                                    termination =
                                        Some(ProviderTermination::from_openai_reason(&reason));
                                }
                                continue;
                            }

                            if event.event_type == "content_block_start" {
                                let index = event.index.unwrap_or(0);
                                if let Some(block) = event.content_block.as_ref() {
                                    replay_blocks.insert(
                                        index,
                                        serde_json::to_value(block)
                                            .expect("native block serializes"),
                                    );
                                    match block.block_type.as_str() {
                                        "text" => {
                                            if let Some(text) =
                                                block.text.as_ref().filter(|text| !text.is_empty())
                                            {
                                                if tx
                                                    .send(Ok(StreamChunk::delta(text.clone())))
                                                    .await
                                                    .is_err()
                                                {
                                                    return;
                                                }
                                            }
                                        }
                                        "thinking" => {
                                            if let Some(thinking) = block
                                                .thinking
                                                .as_ref()
                                                .filter(|thinking| !thinking.is_empty())
                                            {
                                                if tx
                                                    .send(Ok(StreamChunk::reasoning(
                                                        thinking.clone(),
                                                    )))
                                                    .await
                                                    .is_err()
                                                {
                                                    return;
                                                }
                                            }
                                            thinking_blocks.insert(index);
                                        }
                                        "redacted_thinking" => {
                                            thinking_blocks.remove(&index);
                                        }
                                        "tool_use" => {
                                            thinking_blocks.remove(&index);
                                            if let (Some(id), Some(name)) =
                                                (block.id.as_ref(), block.name.as_ref())
                                            {
                                                pending_tool_uses.insert(
                                                    index,
                                                    PendingToolUse {
                                                        id: id.clone(),
                                                        name: name.clone(),
                                                        arguments: block
                                                            .input
                                                            .as_ref()
                                                            .map(|input| {
                                                                serde_json::to_string(&input)
                                                                    .unwrap_or_else(|_| {
                                                                        "{}".to_owned()
                                                                    })
                                                            })
                                                            .unwrap_or_default(),
                                                        has_partial_json: false,
                                                    },
                                                );
                                            }
                                        }
                                        _ => {
                                            thinking_blocks.remove(&index);
                                        }
                                    }
                                }
                            }

                            if event.event_type == "content_block_stop" {
                                let index = event.index.unwrap_or(0);
                                thinking_blocks.remove(&index);
                                if let Some(call) = pending_tool_uses.remove(&index) {
                                    match call.finalize() {
                                        Ok(call) => {
                                            if let Some(block) = replay_blocks.get_mut(&index) {
                                                block["input"] = serde_json::from_str(
                                                    &call.arguments,
                                                )
                                                .expect("finalized tool input is valid JSON");
                                            }
                                            if tx
                                                .send(Ok(StreamChunk::tool_calls(vec![call])))
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                        Err(error) => {
                                            if tx.send(Err(error)).await.is_err() {
                                                return;
                                            }
                                            return;
                                        }
                                    }
                                }
                            }

                            if event.event_type == "content_block_delta" {
                                if let Some(delta) = event.delta {
                                    let index = event.index.unwrap_or(0);
                                    // Thinking block deltas use the `thinking` field
                                    if thinking_blocks.contains(&index) {
                                        if let Some(thinking) = delta.thinking {
                                            if !thinking.is_empty() {
                                                if let Some(block) = replay_blocks.get_mut(&index) {
                                                    append_native_string(
                                                        block, "thinking", &thinking,
                                                    );
                                                }
                                                if tx
                                                    .send(Ok(StreamChunk::reasoning(thinking)))
                                                    .await
                                                    .is_err()
                                                {
                                                    return;
                                                }
                                            }
                                        }
                                        if let Some(signature) = delta.signature
                                            && let Some(block) = replay_blocks.get_mut(&index)
                                        {
                                            append_native_string(block, "signature", &signature);
                                        }
                                    } else if let Some(partial_json) = delta.partial_json {
                                        if let Some(call) = pending_tool_uses.get_mut(&index) {
                                            if !call.has_partial_json {
                                                call.arguments.clear();
                                                call.has_partial_json = true;
                                            }
                                            call.arguments.push_str(partial_json.as_str());
                                        }
                                    } else if let Some(text) = delta.text {
                                        if !text.is_empty() {
                                            if let Some(block) = replay_blocks.get_mut(&index) {
                                                append_native_string(block, "text", &text);
                                            }
                                            if tx.send(Ok(StreamChunk::delta(text))).await.is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(error) => {
                            let _ = tx.send(Err(error)).await;
                            return;
                        }
                    }
                }
            }

            let error = decoder.finish().err().unwrap_or_else(|| {
                crate::failure::ProviderStreamIncomplete::EofWithoutTerminalMarker.into()
            });
            if tx.send(Err(error)).await.is_err() {
                return;
            }
        });

        let chunk_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Box::pin(chunk_stream)
    }
}

#[async_trait]
impl crate::traits::Provider for AnthropicProvider {
    fn keeps_tools_when_disabled(&self, _model: &str) -> bool {
        self.base_url == BASE_URL
    }

    fn usage_api(&self) -> &'static str {
        "messages"
    }
    fn usage_route(&self) -> Option<String> {
        crate::usage::route(&self.base_url, "/v1/messages")
    }

    fn name(&self) -> &str {
        "anthropic"
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            streaming: true,
            vision: true,
            tool_calling: true,
            decision: true,
            embeddings: false,
            transcription: false,
            input_types: ProviderInputCapabilities {
                text: true,
                file: InputTypeSupport::native_inline_only(),
                image: InputTypeSupport::native_inline_only(),
                audio: InputTypeSupport::disabled(),
                video: InputTypeSupport::disabled(),
            },
        }
    }

    fn supports_non_stream_recovery(&self) -> bool {
        true
    }

    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse> {
        let request = crate::tools::policy::prepare_request(self.name(), request)?;
        let mut prepared = prepare_messages_for_provider_async(
            self.name(),
            request.model.as_str(),
            &self.capabilities(),
            request.rendered_messages_with_compiled_prompt().as_slice(),
        )
        .await?;
        crate::tools::policy::prepare_history(self.name(), &mut prepared.messages)?;
        ensure_no_unrendered_attachments(self.name(), &prepared)?;
        let comparison = self.cache_comparison();
        let api_request =
            self.build_native_request(&request, &prepared, false, comparison.as_ref())?;
        let prefix_body = serde_json::to_value(&api_request)?;

        crate::attachments::validate_inline_payload("anthropic", &api_request)?;
        let mut request_builder = self
            .client
            .post(self.messages_url())
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&api_request);
        if let Some(beta) = crate::service_mode::anthropic_beta(
            &request,
            crate::continuation::anthropic_inline_tools(&api_request),
        ) {
            request_builder = request_builder.header("anthropic-beta", beta);
        }
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let native_request_id = crate::usage::native_id(
            response
                .headers()
                .get("request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let body = crate::http::read_response_bytes_bounded(
            response,
            crate::types::ProviderResponseLimits::default().max_transport_bytes,
            "provider_response",
        )
        .await?;
        let api_response =
            decode_anthropic_envelope(&body, None, "provider response body was not valid JSON")
                .map_err(|error| match native_request_id.as_deref() {
                    Some(id) => {
                        let usage = TokenUsage::default().with_request_id(Some(id));
                        crate::usage::with_error_usage(error, &usage)
                    }
                    None => error,
                })?;
        self.finish_native_response(
            api_response,
            &request.model,
            &prefix_body,
            comparison.as_ref(),
            native_request_id.as_deref(),
        )
    }

    async fn stream_chat(
        &self,
        request: ChatRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk>>> {
        let request = crate::tools::policy::prepare_request(self.name(), request)?;
        let mut prepared = prepare_messages_for_provider_async(
            self.name(),
            request.model.as_str(),
            &self.capabilities(),
            request.rendered_messages_with_compiled_prompt().as_slice(),
        )
        .await?;
        crate::tools::policy::prepare_history(self.name(), &mut prepared.messages)?;
        ensure_no_unrendered_attachments(self.name(), &prepared)?;
        let comparison = self.cache_comparison();
        let api_request =
            self.build_native_request(&request, &prepared, true, comparison.as_ref())?;
        let prefix_body = serde_json::to_value(&api_request)?;

        crate::attachments::validate_inline_payload("anthropic", &api_request)?;
        let mut request_builder = self
            .client
            .post(self.messages_url())
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header("content-type", "application/json")
            .json(&api_request);
        if let Some(beta) = crate::service_mode::anthropic_beta(
            &request,
            crate::continuation::anthropic_inline_tools(&api_request),
        ) {
            request_builder = request_builder.header("anthropic-beta", beta);
        }
        let response =
            crate::http::send_stream_request(request_builder, self.timeout_policy).await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let native_request_id = crate::usage::native_id(
            response
                .headers()
                .get("request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let byte_stream = crate::http::bounded_response_stream(
            response,
            crate::types::ProviderResponseLimits::default().max_transport_bytes,
            "provider_stream",
        );

        Ok(Self::decode_stream_with_replay(
            byte_stream,
            Some(StreamReplayContext {
                model: request.model.clone(),
                authority: self.replay_authority.clone(),
                prefix_body,
            }),
            native_request_id,
            comparison,
        ))
    }

    async fn list_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request_builder = self
            .client
            .get(self.models_url())
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", ANTHROPIC_VERSION);
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let api_response: ModelsListResponse = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;

        Ok(api_response
            .data
            .into_iter()
            .map(provider_model_from_anthropic_model_entry)
            .collect())
    }

    async fn warmup(&self) -> Result<crate::ProviderWarmupOutcome> {
        self.list_models().await?;
        Ok(crate::ProviderWarmupOutcome::Completed)
    }
}

fn provider_model_from_anthropic_model_entry(m: AnthropicModelEntry) -> ProviderModelInfo {
    let created = m.created_at.as_ref().and_then(|s| {
        chrono::DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.timestamp())
    });
    let mut capabilities = ProviderModelCapabilities::default();
    // This API lists Claude models available to the Messages API, rather than
    // a mixed inventory of unrelated inference operations.
    capabilities.chat = Some(true);
    if let Some(native) = m.capabilities.as_ref() {
        let mut facts = std::collections::BTreeMap::new();
        if let Some(effort) = native.get("effort") {
            super::read_native_supports(effort, "effort", &mut facts);
        }
        if let Some(thinking) = native.get("thinking") {
            super::read_native_supports(thinking, "thinking", &mut facts);
            if let Some(types) = thinking.get("types") {
                super::read_native_supports(types, "thinking.types", &mut facts);
            }
        }
        super::apply_native_reasoning(&mut capabilities, facts);
    }

    ProviderModelInfo {
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        id: m.id.clone(),
        name: m.display_name,
        description: None,
        created,
        provider: "anthropic".to_owned(),
        owned_by: Some("anthropic".to_owned()),
        limits: ProviderModelLimits {
            max_input_tokens: m.max_input_tokens,
            max_output_tokens: m.max_tokens,
            context_window: match (m.max_input_tokens, m.max_tokens) {
                (Some(i), Some(o)) => Some(i + o),
                _ => None,
            },
        },
        capabilities,
        transcription: None,
        pricing: None,
        active: Some(true),
        family: None,
        lifecycle_status: None,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn disclosed_tools_keep_prefix_in_serialized_payload() {
        let render = |request: ChatRequest| {
            let request = crate::tools::policy::prepare_request("anthropic", request).unwrap();
            serde_json::to_value(
                AnthropicProvider::build_chat_request_with_catalog(
                    &request,
                    None,
                    Vec::new(),
                    false,
                    None,
                )
                .unwrap(),
            )
            .unwrap()
        };
        let mut request = crate::tools::policy::test_request();
        let before = render(request.clone());
        let mut added = request.tools.as_ref().unwrap()[0].clone();
        added.name = "alpha".into();
        request.tools.as_mut().unwrap().push(added);
        let body = render(request);
        assert_eq!(
            body["tools"][0], before["tools"][0],
            "entire previously serialized definition must survive expansion"
        );
        assert_eq!(body["tools"][0]["name"], "lookup");
        assert_eq!(body["tools"][1]["name"], "alpha");
    }

    #[test]
    fn service_speed_preserves_existing_beta_and_resets_on_standard() {
        use pioneer_protocol::{NativeServiceModePlan, ServiceModeParameters as P};
        // Two model-bound contracts: Fast with a required beta, and Fast
        // without one. Standard omits speed on both (no beta-gated field).
        for beta in [Some("fast-mode-2026-02-01"), None] {
            let catalog = crate::generation::test_catalog_model(
                "anthropic",
                "speed-fixture",
                "claude-opus-4-6",
                serde_json::json!({"sourceMetadata":{"experimental":{"modes":{"fast":{
                    "provider":{"body":{"speed":"fast"}, "headers": match beta {
                        Some(token) => serde_json::json!({"anthropic-beta":token}),
                        None => serde_json::json!({}),
                    }}
                }}}}}),
            );
            let Some(pioneer_protocol::SourceServiceModes::Known(modes)) =
                catalog.source_service_modes("anthropic", "speed-fixture")
            else {
                panic!("expected model-bound source contract");
            };
            let pioneer_protocol::SourceServiceMode::Parsed { descriptor } = &modes["fast"] else {
                panic!("expected supported Fast shape");
            };
            let mut req = crate::generation::test_request("speed-fixture");
            for (parameters, expected_speed) in [
                (None, None),                       // legacy/omitted selection
                (Some(P::AnthropicStandard), None), // Native default
                (Some(descriptor.parameters.clone()), Some("fast")),
                (Some(P::AnthropicStandard), None), // explicit reset after Fast
                (None, None),
            ] {
                req.service_mode = parameters.map(|parameters| NativeServiceModePlan {
                    id: if expected_speed.is_some() {
                        "fast"
                    } else {
                        "standard"
                    }
                    .into(),
                    parameters,
                });
                let facts =
                    crate::service_mode::request_fields("anthropic", "messages", &req).unwrap();
                for stream in [false, true] {
                    let body = serde_json::to_value(
                        AnthropicProvider::build_chat_request_with_catalog(
                            &req,
                            None,
                            vec![],
                            stream,
                            Some(&catalog),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(
                        body.get("speed").and_then(serde_json::Value::as_str),
                        expected_speed
                    );
                    assert_eq!(body["model"], "speed-fixture");
                    assert_eq!(facts["body"].get("speed"), body.get("speed"));
                }
                let service_beta = if expected_speed.is_some() { beta } else { None };
                assert_eq!(
                    crate::service_mode::anthropic_beta(&req, false).as_deref(),
                    service_beta
                );
                let expected_header = match service_beta {
                    Some(_) => "inline-tools-2026-09-15,fast-mode-2026-02-01",
                    None => "inline-tools-2026-09-15",
                };
                assert_eq!(
                    crate::service_mode::anthropic_beta(&req, true).as_deref(),
                    Some(expected_header)
                );
                assert_eq!(
                    facts["beta_tokens"],
                    match service_beta {
                        Some(token) => serde_json::json!([token]),
                        None => serde_json::json!([]),
                    }
                );
            }
        }
    }
    #[tokio::test]
    async fn native_disabled_mode_overrides_catalog_veto_and_serializes_messages() {
        let id = "quartz-custom-789";
        let catalog = crate::generation::test_catalog_model(
            "anthropic",
            id,
            "claude-opus-4-6",
            serde_json::json!({"reasoning":true,"thinkingLevelMap":{"off":null}}),
        );
        for thinking_support in [serde_json::json!(true), serde_json::Value::Null] {
            for disabled in [true, false] {
                let parsed = provider_model_from_anthropic_model_entry(serde_json::from_value(serde_json::json!({
                "id":id,"capabilities":{"thinking":{"supported":thinking_support,"types":{"disabled":{"supported":disabled}}}}
            })).unwrap());
                let facts = parsed
                    .capabilities
                    .reasoning
                    .as_ref()
                    .unwrap()
                    .native
                    .clone();
                let mut models = vec![parsed];
                catalog.enrich("anthropic", &mut models);
                let reasoning = models[0].capabilities.reasoning.as_ref().unwrap();
                assert_eq!(reasoning.effort_options.contains(&"none".into()), disabled);
                assert_eq!(reasoning.mandatory, Some(!disabled));
                for selection in [
                    ReasoningConfig::Disabled,
                    ReasoningConfig::Effort(ReasoningEffort::None),
                ] {
                    let mut request = crate::generation::test_request(id);
                    request.reasoning = Some(selection);
                    for stream in [false, true] {
                        let result = crate::generation::with_native_reasoning(
                            "anthropic",
                            true,
                            [(id.into(), facts.clone())].into_iter().collect(),
                            async {
                                AnthropicProvider::build_chat_request_with_catalog(
                                    &request,
                                    None,
                                    vec![],
                                    stream,
                                    Some(&catalog),
                                )
                            },
                        )
                        .await;
                        assert_eq!(result.is_ok(), disabled);
                        if let Ok(body) = result {
                            let body = serde_json::to_value(body).unwrap();
                            assert_eq!(body["thinking"]["type"], "disabled");
                            assert_eq!(body["max_tokens"], 1024);
                            assert!(body.get("output_config").is_none());
                        }
                    }
                }
            }
        }
    }
    #[tokio::test]
    async fn native_partial_facts_override_catalog_and_reach_both_messages_modes() {
        let id = "quartz-custom-783";
        for effort_support in [
            serde_json::json!(true),
            serde_json::json!(false),
            serde_json::Value::Null,
        ] {
            for adaptive in [true, false] {
                let parsed = provider_model_from_anthropic_model_entry(serde_json::from_value(serde_json::json!({
                    "id":id,"capabilities":{
                        "effort":{"supported":effort_support,"high":{"supported":true},"medium":{"supported":false}},
                        "thinking":{"supported":true,"types":{"adaptive":{"supported":adaptive},"enabled":{"supported":null}}}
                    }
                })).unwrap());
                let native = parsed
                    .capabilities
                    .reasoning
                    .as_ref()
                    .unwrap()
                    .native
                    .clone();
                assert_eq!(native["thinking.types.enabled"], None);
                assert_eq!(native["effort.supported"], effort_support.as_bool());
                let catalog = crate::generation::test_catalog_model(
                    "anthropic",
                    id,
                    "claude-opus-4-6",
                    serde_json::json!({"reasoning":false,"compat":{"supportsReasoningEffort":false},
                        "thinkingLevelMap":{"high":null,"medium":"medium"}}),
                );
                let mut models = vec![parsed];
                catalog.enrich("anthropic", &mut models);
                let reasoning = models[0].capabilities.reasoning.as_ref().unwrap();
                assert_eq!(reasoning.native, native);
                assert_eq!(models[0].capabilities.thinking, Some(true));
                assert!(!reasoning.effort_options.contains(&"medium".into()));
                assert_eq!(
                    reasoning.effort_options.contains(&"high".into()),
                    effort_support != serde_json::json!(false)
                );
                for snapshot in [None, Some(&catalog)] {
                    for selection in [
                        None,
                        Some(ReasoningConfig::Effort(ReasoningEffort::High)),
                        Some(ReasoningConfig::Effort(ReasoningEffort::Medium)),
                    ] {
                        let mut request = crate::generation::test_request(id);
                        request.reasoning = selection;
                        for stream in [false, true] {
                            let result = crate::generation::with_native_reasoning(
                                "anthropic",
                                true,
                                [(id.into(), native.clone())].into_iter().collect(),
                                async {
                                    AnthropicProvider::build_chat_request_with_catalog(
                                        &request,
                                        None,
                                        vec![],
                                        stream,
                                        snapshot,
                                    )
                                },
                            )
                            .await;
                            let allowed = selection.is_none()
                                || selection
                                    == Some(ReasoningConfig::Effort(ReasoningEffort::High))
                                    && effort_support != serde_json::json!(false);
                            assert_eq!(result.is_ok(), allowed);
                            if let Ok(body) = result {
                                let body = serde_json::to_value(body).unwrap();
                                assert_eq!(body["max_tokens"], 1024);
                                if selection.is_none() {
                                    assert!(body.get("output_config").is_none());
                                    assert!(body.get("thinking").is_none());
                                } else {
                                    assert_eq!(body["output_config"]["effort"], "high");
                                    if adaptive {
                                        assert_eq!(body["thinking"]["type"], "adaptive");
                                    } else {
                                        assert!(body.get("thinking").is_none());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn source_temperature_denial_applies_in_every_thinking_state() {
        let catalog = crate::generation::test_source_temperature("anthropic", "claude-opus-4-5");
        let mut request = crate::generation::test_request("claude-opus-4-5");
        request.temperature = Some(0.5);
        for stream in [false, true] {
            for selection in [
                None,
                Some(ReasoningConfig::Disabled),
                Some(ReasoningConfig::Effort(ReasoningEffort::High)),
            ] {
                request.reasoning = selection;
                assert!(
                    AnthropicProvider::build_chat_request_with_catalog(
                        &request,
                        None,
                        vec![],
                        stream,
                        Some(&catalog)
                    )
                    .is_err()
                );
            }
            request.reasoning = None;
            let body = serde_json::to_value(
                AnthropicProvider::build_chat_request_with_catalog(
                    &request,
                    None,
                    vec![],
                    stream,
                    None,
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(body["temperature"], 0.5);
        }
    }

    // Synthetic signatures exercise our policy, never vendor cryptography.
    #[test]
    fn production_native_body_preserves_prefix_across_updates_and_restart() {
        use super::super::history_test_support::request;
        let provider = AnthropicProvider::new("test-key");
        let mut req = request(vec![ChatMessage::user("first")]);
        req.model = "claude-sonnet-5-5".into();
        req.compiled_prompt = Some(CompiledPromptPayload {
            observation_manifest: None,
            stable_system_text: "rules".into(),
            dynamic_system_text: "time=one".into(),
            boundary_marker: "boundary".into(),
            full_system_text: "rules\ntime=one".into(),
        });
        req.tools = Some(vec![crate::ToolDefinition {
            name: "read".into(),
            description: "read".into(),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        let build = |p: &AnthropicProvider, r: &ChatRequest| {
            let prepared = prepare_messages_for_provider_model(
                p.name(),
                &r.model,
                &p.capabilities(),
                &r.rendered_messages_with_compiled_prompt(),
            )?;
            p.build_native_request(r, &prepared, false, None)
                .map(|body| serde_json::to_value(body).unwrap())
        };
        let sent = build(&provider, &req).unwrap();
        let response: ApiChatResponse = serde_json::from_value(serde_json::json!({
            "id":"response", "content":[{"type":"thinking","thinking":"reason","signature":"synthetic"},{"type":"redacted_thinking","data":"opaque"},{"type":"text","text":"answer"}],
            "stop_reason":"end_turn", "usage":{"input_tokens":1,"output_tokens":1}
        })).unwrap();
        let decoded = AnthropicProvider::decode_response(response).unwrap();
        let mut state = decoded.provider_replay_state.unwrap();
        crate::continuation::bind_prefix(&mut state, &req.model, &provider.replay_authority, &sent)
            .unwrap();
        let mut answer = ChatMessage::assistant("answer");
        answer.provider_replay_state = Some(state);
        // Native replay proof survives storage. Completion provenance is supplied
        // separately by the trusted cold loader, never accepted from stored JSON.
        let mut answer: ChatMessage =
            serde_json::from_value(serde_json::to_value(answer).unwrap()).unwrap();
        assert!(answer.provenance.is_none());
        let mut unattributed = req.clone();
        unattributed.model = "claude-opus-4-6".into();
        unattributed.messages.push(answer.clone());
        assert!(build(&provider, &unattributed).is_err());
        complete(&mut answer);
        req.messages.push(answer.clone());
        req.messages
            .push(ChatMessage::user("next normal user turn"));
        assert!(build(&provider, &req).is_ok());
        for change in 0..5 {
            let mut changed = req.clone();
            match change {
                0 => changed
                    .compiled_prompt
                    .as_mut()
                    .unwrap()
                    .full_system_text
                    .push_str("timestamp refresh"),
                1 => {
                    changed.compiled_prompt.as_mut().unwrap().full_system_text =
                        "new instructions".into()
                }
                2 => {
                    changed.tools.as_mut().unwrap()[0].parameters =
                        serde_json::json!({"type":"object","required":["path"]})
                }
                3 => changed.messages[0].content = "rewritten prefix".into(),
                _ => {
                    changed.messages[1]
                        .provider_replay_state
                        .as_mut()
                        .unwrap()
                        .payload
                        .as_object_mut()
                        .unwrap()
                        .remove("prefix_proof");
                }
            }
            let result = build(&provider, &changed);
            if change == 2 {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("outside the current permitted set")
                );
            } else if change == 3 {
                assert!(
                    result.is_err(),
                    "rewritten historical user input must be rejected"
                );
            } else {
                let body = result.unwrap();
                assert_eq!(body["system"], sent["system"]);
                assert_eq!(body["tools"], sent["tools"]);
                if change < 3 {
                    assert_eq!(
                        body["messages"].as_array().unwrap().last().unwrap()["role"],
                        "system"
                    );
                }
            }
        }
        let mut disclosed = req.clone();
        disclosed
            .tools
            .as_mut()
            .unwrap()
            .push(crate::ToolDefinition {
                name: "lookup".into(),
                description: "Disclosed tool".into(),
                parameters: serde_json::json!({"type":"object"}),
            });
        let disclosure = build(&provider, &disclosed).unwrap();
        let prefix = disclosure["messages"].as_array().unwrap();
        assert_eq!(
            prefix.last().unwrap()["content"][0]["type"],
            "tool_addition"
        );
        let response: ApiChatResponse = serde_json::from_value(serde_json::json!({
            "id":"ordinary_response", "content":[{"type":"text","text":"ordinary answer"}],
            "stop_reason":"end_turn", "usage":{"input_tokens":1,"output_tokens":1}
        }))
        .unwrap();
        let ordinary = provider
            .finish_native_response(response, &req.model, &disclosure, None, None)
            .unwrap();
        let mut ordinary_answer = ChatMessage::assistant(ordinary.text);
        ordinary_answer.provider_replay_state = ordinary.provider_replay_state;
        complete(&mut ordinary_answer);
        disclosed.messages.push(ordinary_answer);
        disclosed
            .messages
            .push(ChatMessage::user("Observe the new prefix"));
        let continued = build(&AnthropicProvider::new("test-key"), &disclosed).unwrap();
        assert_eq!(continued["tools"], disclosure["tools"]);
        let next = continued["messages"].as_array().unwrap();
        assert_eq!(&next[..prefix.len()], prefix);
        assert_eq!(next.len(), prefix.len() + 2);

        // An unsigned assistant prefill can be rendered normally, but an
        // operator update cannot be appended after it.
        let mut unsigned = req.clone();
        unsigned.messages.truncate(1);
        let unsigned_sent = build(&provider, &unsigned).unwrap();
        let response: ApiChatResponse = serde_json::from_value(serde_json::json!({
            "id":"unsigned", "content":[{"type":"text","text":"prefill"}],
            "stop_reason":"end_turn", "usage":{"input_tokens":1,"output_tokens":1}
        }))
        .unwrap();
        let decoded = provider
            .finish_native_response(response, &unsigned.model, &unsigned_sent, None, None)
            .unwrap();
        let mut prefill = ChatMessage::assistant(decoded.text);
        prefill.provider_replay_state = decoded.provider_replay_state;
        unsigned.messages.push(prefill);
        unsigned.compiled_prompt.as_mut().unwrap().full_system_text = "Updated rules".into();
        unsigned.tools.as_mut().unwrap()[0].description = "Updated schema".into();
        let rewritten = build(&provider, &unsigned).unwrap();
        assert_eq!(rewritten["system"], "Updated rules");
        assert_eq!(rewritten["tools"][0]["description"], "Updated schema");
        assert_eq!(rewritten["messages"].as_array().unwrap().len(), 2);
        assert_eq!(rewritten["messages"][1]["role"], "assistant");

        let mut revoked_signed = req.clone();
        revoked_signed.tools = None;
        assert!(
            build(&provider, &revoked_signed)
                .unwrap_err()
                .to_string()
                .contains("outside the current permitted set")
        );

        // Revoke one root definition and one inline definition with a user
        // message at the tail, so inline replay would otherwise be applicable.
        let mut revoked = req.clone();
        revoked.messages.truncate(1);
        let tool = |name: &str| crate::ToolDefinition {
            name: name.into(),
            description: format!("definition for {name}"),
            parameters: serde_json::json!({"type":"object"}),
        };
        revoked.tools = Some(vec![tool("keep"), tool("revoke_root")]);
        let mut previous = build(&provider, &revoked).unwrap();
        for (index, removed) in ["revoke_root", "revoke_inline"].into_iter().enumerate() {
            let reply: ApiChatResponse = serde_json::from_value(serde_json::json!({
                "id":format!("unsigned_{index}"), "content":[{"type":"text","text":format!("answer {index}")}],
                "stop_reason":"end_turn", "usage":{"input_tokens":1,"output_tokens":1}
            })).unwrap();
            let response = provider
                .finish_native_response(reply, &revoked.model, &previous, None, None)
                .unwrap();
            let mut message = ChatMessage::assistant(response.text);
            message.provider_replay_state = response.provider_replay_state;
            revoked.messages.push(message);
            revoked.messages.push(ChatMessage::user("Continue"));
            let mut disabled = revoked.clone();
            disabled
                .tools
                .as_mut()
                .unwrap()
                .retain(|definition| definition.name != removed);
            disabled.tool_choice = Some(ToolChoice::None);
            let body = build(&provider, &disabled).unwrap();
            assert!(!body.to_string().contains(removed));
            assert_eq!(body["tools"][0]["name"], "keep");
            assert_eq!(body["tool_choice"]["type"], "none");

            if index == 0 {
                revoked.tools.as_mut().unwrap().push(tool("revoke_inline"));
                previous = build(&provider, &revoked).unwrap();
                assert_eq!(
                    previous["messages"].as_array().unwrap().last().unwrap()["content"][0]["tool"]
                        ["definition"]["name"],
                    "revoke_inline"
                );
            }
        }

        let restarted = AnthropicProvider::new("test-key");
        assert!(
            build(&restarted, &req).is_ok(),
            "reconstructed adapters retain the configured transport identity"
        );
        assert!(build(&AnthropicProvider::new("rotated-key"), &req).is_ok());
        assert!(
            build(
                &AnthropicProvider::with_base_url("test-key", "https://other.example"),
                &req
            )
            .is_err()
        );
        let mut legacy = req.clone();
        let payload = legacy.messages[1]
            .provider_replay_state
            .as_mut()
            .unwrap()
            .payload
            .as_object_mut()
            .unwrap();
        payload.remove("prefix_context");
        payload.get_mut("prefix_proof").unwrap()["authority"] =
            serde_json::json!("0123456789abcdef0123456789abcdef");
        legacy.compiled_prompt.as_mut().unwrap().full_system_text = "rules time=two".into();
        assert!(
            build(&restarted, &legacy).is_ok(),
            "legacy instance proofs must defer native binding validation to Messages"
        );
        let mut foreign = req.clone();
        foreign.model = "claude-opus-4-6".into();
        assert!(
            build(&provider, &foreign).is_ok(),
            "completed foreign-model state is projected as portable history"
        );
        assert!(
            answer
                .provider_replay_state
                .unwrap()
                .payload
                .get("prefix_proof")
                .is_some()
        );
        let mut unbound = req.clone();
        unbound.model = "claude-opus-4-6".into();
        let state = unbound.messages[1].provider_replay_state.as_mut().unwrap();
        state.model = Some(unbound.model.clone());
        state
            .payload
            .as_object_mut()
            .unwrap()
            .remove("prefix_proof");
        unbound.compiled_prompt.as_mut().unwrap().full_system_text =
            "changed unbound profile".into();
        assert!(
            build(&provider, &unbound).is_ok(),
            "documented old generation does not bind prefix"
        );
    }

    #[test]
    fn signed_prefix_reconstruction_replays_prior_updates_and_parallel_results() {
        use super::super::history_test_support::request;
        let provider = AnthropicProvider::new("fixture");
        let mut req = request(vec![
            ChatMessage::system("rules time=1"),
            ChatMessage::user("inspect"),
        ]);
        req.model = "claude-sonnet-5-5".into();
        req.tools = Some(vec![crate::ToolDefinition {
            name: "inspect".into(),
            description: "inspect".into(),
            parameters: serde_json::json!({"type":"object"}),
        }]);
        let build = |request: &ChatRequest, stream| {
            let prepared = prepare_messages_for_provider_model(
                provider.name(),
                &request.model,
                &provider.capabilities(),
                &request.rendered_messages_with_compiled_prompt(),
            )
            .unwrap();
            provider
                .build_native_request(request, &prepared, stream, None)
                .unwrap()
        };
        let mut previous_wire = build(&req, false);
        for round in 0..3 {
            let blocks: Vec<_> = (0..2).map(|index| serde_json::json!({
                "type":"tool_use", "id":format!("call_{round}_{index}"), "name":"inspect", "input":{}
            })).collect();
            let response = AnthropicProvider::decode_response(serde_json::from_value(serde_json::json!({
                "content":[{"type":"thinking", "thinking":"reason", "signature":format!("synthetic_{round}")},
                    blocks[0], blocks[1]], "stop_reason":"tool_use"
            })).unwrap()).unwrap();
            let calls = response.tool_calls.clone();
            let mut state = response.provider_replay_state.unwrap();
            crate::continuation::bind_prefix(
                &mut state,
                &req.model,
                &provider.replay_authority,
                &previous_wire,
            )
            .unwrap();
            let message = ChatMessage::assistant_tool_calls_with_provider_state(
                Some(response.text),
                response.reasoning_content,
                calls.clone(),
                Some(state),
            );
            req.messages
                .push(serde_json::from_value(serde_json::to_value(message).unwrap()).unwrap());
            req.messages.extend(
                calls
                    .iter()
                    .map(|call| ChatMessage::tool_result(&call.id, &call.name, "ok")),
            );
            req.messages[0].content = format!("rules time={}", round + 2);
            let wire = build(&req, false);
            let mut stream_wire = build(&req, true);
            stream_wire.as_object_mut().unwrap().remove("stream");
            assert_eq!(stream_wire, wire);
            assert_eq!(wire["system"], "rules time=1");
            let preceding = previous_wire["messages"].as_array().unwrap();
            assert_eq!(
                &wire["messages"].as_array().unwrap()[..preceding.len()],
                preceding
            );
            assert_eq!(
                wire["messages"].as_array().unwrap().last().unwrap()["role"],
                "system"
            );
            previous_wire = wire;
        }
    }

    #[test]
    fn full_native_response_survives_storage_and_replays_without_regrouping() {
        let response: ApiChatResponse = serde_json::from_str(include_str!(
            "../../tests/fixtures/history/anthropic-interleaved.json"
        ))
        .unwrap();
        let raw: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/history/anthropic-interleaved.json"
        ))
        .unwrap();
        let decoded = AnthropicProvider::decode_response(response).unwrap();
        assert_eq!(decoded.text, "beforebetween");
        assert_eq!(decoded.tool_calls.len(), 2);
        let mut message = ChatMessage::assistant_tool_calls_with_provider_state(
            Some(decoded.text),
            decoded.reasoning_content,
            decoded.tool_calls,
            decoded.provider_replay_state,
        );
        message.provider_replay_state.as_mut().unwrap().model = Some("fixture".into());
        let stored: ChatMessage =
            serde_json::from_str(&serde_json::to_string(&message).unwrap()).unwrap();
        let projected =
            crate::history::project_messages_for_provider("anthropic", "fixture", &[stored])
                .unwrap();
        let (_, wire) = render_messages(&projected);
        assert_eq!(
            serde_json::to_value(&wire[0]).unwrap()["content"],
            raw["content"]
        );
    }

    #[test]
    fn ordered_v2_replay_preserves_blocks_without_bypassing_tool_input_validation() {
        let provider = AnthropicProvider::new("fixture");
        for input in [
            Some(serde_json::json!({"nested":{"values":[null,true,2,"text"]}})),
            Some(serde_json::json!([])),
            Some(serde_json::json!(42)),
            Some(serde_json::Value::Null),
            Some(serde_json::json!("private-input")),
            None,
        ] {
            let mut call = serde_json::json!({"type":"tool_use","id":"call_1","name":"clock"});
            if let Some(input) = input.as_ref() {
                call["input"] = input.clone();
            }
            let blocks = serde_json::json!([
                {"type":"text","text":"before"},
                call,
                {"type":"text","text":"after"}
            ]);
            let mut assistant = ChatMessage::assistant("beforeafter");
            assistant.provider_replay_state = Some(ProviderReplayState::for_model(
                "anthropic",
                "claude-sonnet-4-5",
                serde_json::json!({"schema_version":2,"blocks":blocks}),
            ));
            let original = assistant.provider_replay_state.clone();
            let prepared = prepare_messages_for_provider_model(
                provider.name(),
                "claude-sonnet-4-5",
                &provider.capabilities(),
                &[assistant],
            )
            .unwrap();
            let rendered = AnthropicProvider::prepare_messages(&prepared);
            if input.as_ref().is_some_and(serde_json::Value::is_object) {
                let (_, messages) = rendered.unwrap();
                assert_eq!(
                    serde_json::to_value(messages).unwrap()[0]["content"],
                    blocks
                );
            } else {
                let error = rendered.unwrap_err().to_string();
                assert!(error.contains("Anthropic tool_use input must be a JSON object"));
                assert!(!error.contains("private-input"));
            }
            assert_eq!(prepared.messages[0].provider_replay_state, original);
        }
    }

    #[tokio::test]
    async fn streamed_native_block_indexes_preserve_signed_redacted_and_tool_parts() {
        use super::super::history_test_support::{request, serve_sse};
        let (base, server) = serve_sse(include_str!(
            "../../tests/fixtures/history/anthropic-interleaved.sse"
        ))
        .await;
        let provider = crate::ProviderRegistry::with_provider(
            "anthropic",
            std::sync::Arc::new(AnthropicProvider::with_base_url_and_timeout_policy(
                "key",
                base,
                Default::default(),
            )),
        )
        .get_or_create("anthropic")
        .unwrap();
        let mut stream = provider
            .stream_chat(request(vec![ChatMessage::user("start")]))
            .await
            .unwrap();
        let mut calls = Vec::new();
        let mut state = None;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.unwrap();
            calls.extend(chunk.tool_calls);
            if chunk.provider_replay_state.is_some() {
                state = chunk.provider_replay_state;
            }
        }
        server.await.unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|call| call.id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        let state = state.unwrap();
        assert_eq!(
            state.payload["blocks"],
            serde_json::json!([
                {"type":"thinking","thinking":"first","signature":"signed-1"},
                {"type":"tool_use","id":"a","name":"first","input":{"x":1}},
                {"type":"text","text":"between"},
                {"type":"redacted_thinking","data":"opaque-redacted"},
                {"type":"tool_use","id":"b","name":"second","input":{}}
            ])
        );
    }

    #[tokio::test]
    async fn shared_stream_decoder_binds_ordered_blocks_to_actual_outbound_prefix() {
        use super::super::history_test_support::request;
        use futures_util::stream;

        let provider = AnthropicProvider::new("test-key");
        let mut req = request(vec![
            ChatMessage::system("rules"),
            ChatMessage::user("start"),
        ]);
        req.model = "claude-sonnet-5-5".into();
        let prepared = prepare_messages_for_provider_model(
            provider.name(),
            &req.model,
            &provider.capabilities(),
            &req.messages,
        )
        .unwrap();
        let sent = serde_json::to_value(
            provider
                .build_native_request(&req, &prepared, true, None)
                .unwrap(),
        )
        .unwrap();
        let input = include_str!("../../tests/fixtures/history/anthropic-interleaved.sse");
        let bytes = input
            .as_bytes()
            .iter()
            .map(|byte| Ok(bytes::Bytes::copy_from_slice(&[*byte])))
            .collect::<Vec<_>>();
        let chunks = AnthropicProvider::decode_stream_with_replay(
            Box::pin(stream::iter(bytes)),
            Some(StreamReplayContext {
                model: req.model.clone(),
                authority: provider.replay_authority.clone(),
                prefix_body: sent.clone(),
            }),
            Some("native-header-request".into()),
            None,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(
            chunks
                .first()
                .unwrap()
                .usage
                .as_ref()
                .unwrap()
                .request_id
                .as_deref(),
            Some("native-header-request"),
            "binding native replay must preserve the independently observed request header"
        );
        assert_eq!(
            chunks.last().unwrap().termination,
            Some(ProviderTermination::ToolCalls)
        );
        let state = chunks
            .into_iter()
            .find_map(|chunk| chunk.provider_replay_state)
            .unwrap();
        assert_eq!(state.payload["blocks"][0]["signature"], "signed-1");
        assert_eq!(state.payload["blocks"][2]["text"], "between");
        assert_eq!(state.payload["blocks"][3]["data"], "opaque-redacted");
        let state: ProviderReplayState =
            serde_json::from_value(serde_json::to_value(state).unwrap()).unwrap();
        let mut next = sent;
        next["messages"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "role":"assistant", "content":state.payload["blocks"]
            }));
        let validate = |body: &serde_json::Value| {
            crate::continuation::validate_prefix(
                body,
                std::iter::once((1, state.clone())),
                &req.model,
                &provider.replay_authority,
            )
        };
        assert!(validate(&next).is_ok());
        next["system"] = serde_json::json!("changed rules");
        assert!(validate(&next).is_err());
    }

    #[test]
    fn native_tool_modes_and_parallel_control_are_nested() {
        for parallel in [None, Some(true), Some(false)] {
            for (choice, expected) in [
                (ToolChoice::Auto, "auto"),
                (ToolChoice::None, "none"),
                (ToolChoice::Required, "any"),
                (
                    ToolChoice::Tool {
                        name: "lookup".into(),
                    },
                    "tool",
                ),
            ] {
                let value = serde_json::to_value(AnthropicProvider::convert_tool_choice(
                    Some(choice),
                    parallel,
                ))
                .unwrap();
                assert_eq!(value["type"], expected);
                if let Some(enabled) = parallel {
                    assert_eq!(value["disable_parallel_tool_use"], !enabled);
                } else {
                    assert!(value.get("disable_parallel_tool_use").is_none());
                }
            }
        }
        let default_choice =
            serde_json::to_value(AnthropicProvider::convert_tool_choice(None, Some(false)))
                .unwrap();
        assert_eq!(
            default_choice,
            serde_json::json!({"type":"auto","disable_parallel_tool_use":true})
        );
    }

    #[test]
    fn usage_normalization_preserves_input_without_optional_cache_counters() {
        let complete: super::ApiUsage = serde_json::from_value(serde_json::json!({
            "input_tokens":10,"cache_read_input_tokens":100,"cache_creation_input_tokens":20,"output_tokens":8
        })).unwrap();
        assert_eq!(complete.normalized().input_tokens, Some(130));
        assert_eq!(complete.normalized().output_tokens, Some(8));
        let missing: super::ApiUsage = serde_json::from_value(serde_json::json!({
            "input_tokens":10,"output_tokens":8
        }))
        .unwrap();
        assert_eq!(missing.normalized().input_tokens, None);
        assert_eq!(missing.normalized().uncached_input_tokens, Some(10));
        assert_eq!(missing.normalized().output_tokens, Some(8));
    }

    use super::*;
    use crate::attachments::{prepare_messages_for_provider, prepare_messages_for_provider_model};
    use crate::traits::Provider;
    use crate::types::{
        ChatMessage, CompiledPromptPayload, MessageProvenance, MessageSourceRef,
        ProviderReplayState, ReasoningConfig, ReasoningEffort,
    };

    fn complete(message: &mut ChatMessage) {
        message.provenance = Some(MessageProvenance {
            logical_turn_id: Some("turn".into()),
            workspace_id: "workspace".into(),
            thread_id: "thread".into(),
            context_thread: None,
            unit_id: "answer".into(),
            sources: vec![MessageSourceRef {
                scope: "event:turn".into(),
                id: "source".into(),
                version: "revision:1".into(),
            }],
            complete: true,
            protected_input: false,
            inherited: false,
            source_aliases: vec![],
            ambiguous_input_aliases: vec![],
        });
    }

    #[test]
    fn foreign_reasoning_is_present_in_anthropic_wire_as_unsigned_text() {
        let provider = AnthropicProvider::new("test-key");
        let mut message = ChatMessage::assistant("answer");
        message.provider_replay_state = Some(ProviderReplayState::for_model(
            "openrouter",
            "source-model",
            serde_json::json!({"reasoning_details":[{
                "type":"reasoning.summary","summary":"meaningful rationale"
            }]}),
        ));
        complete(&mut message);
        let canonical = message.clone();
        let prepared = prepare_messages_for_provider_model(
            provider.name(),
            "claude-target",
            &provider.capabilities(),
            &[message],
        )
        .unwrap();
        let (_, wire) = AnthropicProvider::prepare_messages(&prepared).unwrap();
        let json = serde_json::to_string(&wire).unwrap();
        assert!(json.contains("meaningful rationale"));
        assert!(json.contains("portable unsigned text"));
        assert!(!json.contains("reasoning_details"));
        assert!(canonical.provider_replay_state.is_some());
    }

    #[test]
    fn multiblock_thinking_is_not_duplicated_on_anthropic_wire() {
        let provider = AnthropicProvider::new("test-key");
        let mut canonical = ChatMessage::assistant("answer");
        canonical.reasoning_content = Some("first second".into());
        canonical.provider_replay_state = Some(ProviderReplayState::for_model(
            "anthropic",
            "source-model",
            serde_json::json!({"blocks":[
                {"type":"thinking","thinking":"first ","signature":"opaque-one"},
                {"type":"thinking","thinking":"second","signature":"opaque-two"}
            ]}),
        ));
        complete(&mut canonical);
        let prepared = prepare_messages_for_provider_model(
            provider.name(),
            "different-model",
            &provider.capabilities(),
            &[canonical.clone()],
        )
        .unwrap();
        let (_, wire) = AnthropicProvider::prepare_messages(&prepared).unwrap();
        let json = serde_json::to_string(&wire).unwrap();
        assert_eq!(json.matches("first second").count(), 1);
        assert!(!json.contains("opaque-one"));
        let compatible = prepare_messages_for_provider_model(
            provider.name(),
            "source-model",
            &provider.capabilities(),
            &[canonical.clone()],
        )
        .unwrap();
        let (_, exact_wire) = AnthropicProvider::prepare_messages(&compatible).unwrap();
        let exact_json = serde_json::to_string(&exact_wire).unwrap();
        assert!(exact_json.contains("opaque-one"));
        assert!(exact_json.contains("opaque-two"));
        assert!(
            !exact_json.contains("first second"),
            "common reasoning must not be emitted alongside signed blocks"
        );
        assert_eq!(canonical.reasoning_content.as_deref(), Some("first second"));
        assert!(canonical.provider_replay_state.is_some());
    }

    fn render_messages(messages: &[ChatMessage]) -> (Option<String>, Vec<ApiMessage>) {
        let provider = AnthropicProvider::new("test-key");
        let prepared =
            prepare_messages_for_provider(provider.name(), &provider.capabilities(), messages)
                .expect("prepare_messages_for_provider should succeed");
        AnthropicProvider::prepare_messages(&prepared)
            .expect("anthropic message rendering should succeed")
    }

    #[test]
    fn creates_with_api_key() {
        let provider = AnthropicProvider::new("sk-ant-test-key");
        assert_eq!(provider.api_key, "sk-ant-test-key");
        assert_eq!(provider.base_url, BASE_URL);
    }

    #[test]
    fn custom_base_url_keeps_prefix_without_double_slash() {
        let provider = AnthropicProvider::with_base_url("key", "http://localhost:9090/gateway/");
        assert_eq!(
            provider.models_url(),
            "http://localhost:9090/gateway/v1/models"
        );
    }

    #[test]
    fn native_effort_and_thinking_are_independent_and_names_are_not_facts() {
        for id in ["claude-opus-4-8", "quartz-custom-784"] {
            let unknown = provider_model_from_anthropic_model_entry(
                serde_json::from_value(serde_json::json!({"id":id})).unwrap(),
            );
            assert!(unknown.capabilities.reasoning.is_none());
            assert!(unknown.capabilities.thinking.is_none());
            let native = provider_model_from_anthropic_model_entry(serde_json::from_value(serde_json::json!({"id":id,
                "max_input_tokens":200000,"max_tokens":64000,
                "capabilities":{"effort":{"supported":true,"high":{"supported":true}},"thinking":{"supported":false}}})).unwrap());
            assert_eq!(native.capabilities.thinking, Some(false));
            let reasoning = native.capabilities.reasoning.as_ref().unwrap();
            assert_eq!(reasoning.supported, Some(true));
            assert_eq!(reasoning.effort_options, vec!["high"]);
            assert_eq!(native.limits.context_window, Some(264000));
        }
    }

    #[test]
    fn prepare_messages_replays_signed_thinking_blocks_before_tool_calls() {
        let message = ChatMessage::assistant_tool_calls_with_provider_state(
            None::<String>,
            Some("summary"),
            vec![ProviderToolCall {
                id: "call_1".to_owned(),
                name: "read_file".to_owned(),
                arguments: "{}".to_owned(),
            }],
            Some(ProviderReplayState::new(
                "anthropic",
                serde_json::json!({
                    "blocks": [{
                        "type": "thinking",
                        "thinking": "summary",
                        "signature": "opaque-signature"
                    }]
                }),
            )),
        );

        let (_, messages) = render_messages(&[message]);

        assert!(matches!(
            &messages[0].content[0],
            ApiMessageContentBlock::Thinking { thinking, signature }
                if thinking == "summary" && signature == "opaque-signature"
        ));
        assert!(matches!(
            &messages[0].content[1],
            ApiMessageContentBlock::ToolUse { id, .. } if id == "call_1"
        ));
    }

    #[test]
    fn compiled_prompt_payload_overrides_raw_system_messages() {
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "claude-sonnet-4-20250514".into(),
            messages: vec![
                ChatMessage::system("legacy system prompt should be ignored"),
                ChatMessage::user("turn-facts-2026-11-02\nHello"),
            ],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: Some(CompiledPromptPayload {
                observation_manifest: None,
                stable_system_text: "Stable rules".to_owned(),
                dynamic_system_text: "Dynamic runtime".to_owned(),
                boundary_marker: "<!-- PIONEER_PROMPT_CACHE_BOUNDARY -->".to_owned(),
                full_system_text:
                    "Stable rules\n<!-- PIONEER_PROMPT_CACHE_BOUNDARY -->\nDynamic runtime"
                        .to_owned(),
            }),
        };

        let rendered_messages = request.rendered_messages_with_compiled_prompt();
        let (system, api_messages) = render_messages(&rendered_messages);
        assert_eq!(
            system.as_deref(),
            Some("Stable rules\n<!-- PIONEER_PROMPT_CACHE_BOUNDARY -->\nDynamic runtime")
        );
        assert_eq!(api_messages.len(), 1);
        assert_eq!(api_messages[0].role, "user");
        assert!(
            serde_json::to_string(&api_messages)
                .unwrap()
                .contains("turn-facts-2026-11-02")
        );
        assert!(!system.unwrap().contains("turn-facts-2026-11-02"));
    }

    #[test]
    fn api_request_serializes_correctly() {
        let request = ApiChatRequest {
            cache_control: None,
            generation: Default::default(),
            model: "claude-sonnet-4-20250514".into(),
            messages: vec![ApiMessage {
                role: "user".into(),
                content: vec![ApiMessageContentBlock::Text {
                    text: "Hello".into(),
                }],
            }],
            max_tokens: 8192,
            temperature: Some(0.7),
            system: Some("Be helpful".into()),
            tools: None,
            tool_choice: None,
            output_config: None,
            stream: false,
        };

        let json = serde_json::to_string(&request).unwrap();

        assert!(json.contains("claude-sonnet-4-20250514"));
        assert!(json.contains("\"role\":\"user\""));
        assert!(json.contains("\"max_tokens\":8192"));
        assert!(json.contains("\"temperature\":0.7"));
        assert!(json.contains("\"system\":\"Be helpful\""));
        assert!(!json.contains("\"output_config\""));
        // stream=false should be omitted via skip_serializing_if
        assert!(!json.contains("\"stream\""));
    }

    #[test]
    fn api_response_empty_content() {
        let json = r#"{"content": []}"#;
        let response: ApiChatResponse = serde_json::from_str(json).unwrap();
        assert!(response.content.is_empty());
    }

    #[tokio::test]
    async fn chat_fails_without_valid_key() {
        let provider = AnthropicProvider::new("sk-ant-invalid-key");
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "claude-sonnet-4-20250514".into(),
            messages: vec![ChatMessage::user("Hello")],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };

        let result = provider.chat(request).await;
        assert!(result.is_err());
    }

    #[test]
    fn default_endpoint_and_capabilities() {
        let provider = AnthropicProvider::new("key");
        assert_eq!(
            provider.messages_url(),
            "https://api.anthropic.com/v1/messages"
        );
        let caps = provider.capabilities();
        assert!(caps.streaming);
        assert!(caps.vision);
    }

    #[test]
    fn system_messages_are_extracted_without_changing_conversation_text() {
        let cases: [(Vec<ChatMessage>, Option<&str>, &[(&str, Option<&str>)]); 3] = [
            (
                vec![
                    ChatMessage::system("Be helpful"),
                    ChatMessage::user("Hello"),
                    ChatMessage::assistant("Hi!"),
                ],
                Some("Be helpful"),
                &[("user", Some("Hello")), ("assistant", Some("Hi!"))],
            ),
            (
                vec![
                    ChatMessage::system("First instruction"),
                    ChatMessage::system("Second instruction"),
                    ChatMessage::user("Hello"),
                ],
                Some("First instruction\n\nSecond instruction"),
                &[("user", Some("Hello"))],
            ),
            (
                vec![ChatMessage::user("Hello")],
                None,
                &[("user", Some("Hello"))],
            ),
        ];
        for (messages, expected_system, expected_conversation) in cases {
            let (system, api_messages) = render_messages(&messages);
            assert_eq!(system.as_deref(), expected_system);
            let actual = api_messages
                .iter()
                .map(|message| {
                    let first_text = match message.content.first() {
                        Some(ApiMessageContentBlock::Text { text }) => Some(text.as_str()),
                        _ => None,
                    };
                    (message.role.as_str(), first_text)
                })
                .collect::<Vec<_>>();
            assert_eq!(actual.as_slice(), expected_conversation);
        }
    }
}

#[cfg(test)]
mod media_contract_tests {
    use super::*;
    use crate::attachments::regression as fixture;
    use crate::{Provider, ProviderToolCall};
    use std::sync::Arc;
    #[tokio::test]
    async fn parallel_tool_media_stays_nested_and_next_round_history_is_preserved() {
        let provider = AnthropicProvider::new("unused");
        let state = Arc::new(fixture::state("anthropic", "media", serde_json::json!({})));
        let calls = |ids: &[&str]| {
            ids.iter()
                .map(|id| ProviderToolCall {
                    id: (*id).into(),
                    name: "read".into(),
                    arguments: "{}".into(),
                })
                .collect()
        };
        let mut a = crate::ChatMessage::tool_result("A", "read", "A text");
        a.content_parts.push(fixture::part(
            InputContentType::Image,
            "image/png",
            &fixture::image(image::ImageFormat::Png, 1, 1),
        ));
        let mut b = crate::ChatMessage::tool_result("B", "read", "B text");
        b.content_parts.push(fixture::part(
            InputContentType::File,
            "application/pdf",
            &fixture::pdf(1),
        ));
        let mut c = crate::ChatMessage::tool_result("C", "read", "C text");
        c.content_parts.push(fixture::part(
            InputContentType::Image,
            "image/png",
            &fixture::image(image::ImageFormat::Png, 2, 1),
        ));
        let mut request = fixture::request("media", vec![]);
        request.messages = vec![
            crate::ChatMessage::assistant_tool_calls(None::<String>, calls(&["A", "B"])),
            a,
            b,
            crate::ChatMessage::assistant_tool_calls(None::<String>, calls(&["C"])),
            c,
            crate::ChatMessage::assistant("finished"),
        ];
        let budget = fixture::scoped(state.clone(), provider.prepare_input_budget(request))
            .await
            .unwrap();
        assert_eq!(budget.media.len(), 3);
        for _ in 0..2 {
            // Same prepared history used for normal, stream and replay serialization.
            let prepared = fixture::scoped(
                state.clone(),
                crate::attachments::prepare_messages_for_provider_async(
                    "anthropic",
                    "media",
                    &provider.capabilities(),
                    &budget.request.messages,
                ),
            )
            .await
            .unwrap();
            let (_, messages) = AnthropicProvider::prepare_messages(&prepared).unwrap();
            let mut wire = serde_json::to_value(messages).unwrap();
            assert_eq!(wire.as_array().unwrap().len(), 5);
            assert_eq!(wire[1]["role"], "user");
            assert_eq!(wire[1]["content"].as_array().unwrap().len(), 2);
            for (index, id, kind, text) in
                [(0, "A", "image", "A text"), (1, "B", "document", "B text")]
            {
                let result = &wire[1]["content"][index];
                assert_eq!(result["type"], "tool_result");
                assert_eq!(result["tool_use_id"], id);
                assert_eq!(result["content"][0]["text"], text);
                assert_eq!(result["content"][1]["type"], kind);
            }
            for (turn, index, id, message_index) in [(1, 0, "A", 1), (1, 1, "B", 2), (3, 0, "C", 4)]
            {
                let crate::AttachmentDataSource::Bytes { base64_data } =
                    &fixture::attachment(&budget.request.messages[message_index].content_parts[0])
                        .source
                else {
                    panic!("budget must pin bytes")
                };
                assert_eq!(
                    wire[turn]["content"][index]["content"][1]["source"]["data"],
                    *base64_data
                );
                wire[turn]["content"][index]["content"][1]["source"]["data"] =
                    serde_json::json!(format!("<{id}>"));
            }
            let expected: serde_json::Value = serde_json::from_str(include_str!(
                "../../tests/fixtures/capabilities/anthropic-parallel-results.json"
            ))
            .unwrap();
            assert_eq!(wire, expected);
            assert_eq!(wire[2]["role"], "assistant");
            assert_eq!(wire[3]["content"][0]["tool_use_id"], "C");
            assert_eq!(wire[4]["content"][0]["text"], "finished");
        }
    }
}

#[cfg(test)]
#[path = "wire_tests/anthropic.rs"]
mod wire_contract_tests;

#[cfg(test)]
mod cache_diagnostics_tests {
    use super::*;
    use crate::ChatMessage;
    use crate::traits::Provider;
    use serde_json::{Value, json};

    #[test]
    fn native_diagnostic_union_preserves_null_pending_and_bounded_reasons() {
        for diagnostic in [
            None,
            Some(Value::Null),
            Some(json!({"cache_miss_reason":null})),
            Some(
                json!({"cache_miss_reason":{"type":"system_changed", "cache_missed_input_tokens":42, "raw":"private"},"raw":"private"}),
            ),
            Some(json!({"cache_miss_reason":{"type":"unavailable"}})),
            Some(json!({"cache_miss_reason":{"type":"unknown_vendor_reason","raw":"private"}})),
        ] {
            let mut wire = json!({"id":"msg_native","content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":2}});
            if let Some(diagnostic) = diagnostic.as_ref() {
                wire["diagnostics"] = diagnostic.clone();
            }
            let response =
                AnthropicProvider::decode_response(serde_json::from_value(wire).unwrap()).unwrap();
            let usage = response.usage.unwrap();
            assert_eq!(usage.input_tokens, Some(1));
            let result = usage
                .prompt_cache_diagnostics
                .as_ref()
                .and_then(|v| v.get("response"));
            match diagnostic {
                None => assert!(result.is_none()),
                Some(Value::Null) => assert_eq!(result, Some(&Value::Null)),
                Some(value) if value["cache_miss_reason"]["type"] == "unknown_vendor_reason" => {
                    assert!(result.is_none())
                }
                Some(value) => {
                    assert_eq!(
                        result.unwrap()["cache_miss_reason"]["type"],
                        value["cache_miss_reason"]["type"]
                    );
                    assert!(!result.unwrap().to_string().contains("private"));
                    if value["cache_miss_reason"].is_null() {
                        assert!(result.unwrap()["cache_miss_reason"].is_null());
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn completed_json_message_becomes_next_request_comparison() {
        let provider = AnthropicProvider::new("native-json-comparison-fixture-key");
        crate::prompt_cache::scope("native-json-diag-workspace", "owner", "main", async {
            let request = super::super::history_test_support::request(vec![ChatMessage::user("hello")]);
            let prepared = crate::attachments::prepare_messages_for_provider(
                provider.name(), &provider.capabilities(), &request.messages).unwrap();
            for (id, diagnostic, expected_previous) in [
                ("msg_json_first", Value::Null, None),
                ("msg_json_second", json!({"cache_miss_reason":{"type":"messages_changed","cache_missed_input_tokens":7}}), Some("msg_json_first")),
            ] {
                let comparison = provider.cache_comparison().unwrap();
                let body = provider.build_native_request(&request, &prepared, false, Some(&comparison)).unwrap();
                assert_eq!(body["diagnostics"]["previous_message_id"], json!(expected_previous));
                let wire = json!({"id":id,"content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn",
                    "diagnostics":diagnostic,"usage":{"input_tokens":1,"cache_read_input_tokens":0,"cache_creation_input_tokens":0,"output_tokens":2}});
                let response = provider.finish_native_response(serde_json::from_value(wire).unwrap(),
                    &request.model, &body, Some(&comparison), Some("native-json-header")).unwrap();
                let usage = response.usage.unwrap();
                assert_eq!(usage.request_id.as_deref(), Some("native-json-header"));
                assert_eq!(usage.prompt_cache_comparison_response_id.as_deref(), expected_previous);
                assert_eq!(usage.prompt_cache_diagnostics, Some(json!({"protocol":"anthropic_messages",
                    "previous_message_id":expected_previous,"response":diagnostic})));
                let next = AnthropicProvider::new("native-json-comparison-fixture-key").cache_comparison().unwrap();
                let next_body = provider.build_native_request(&request, &prepared, false, Some(&next)).unwrap();
                assert_eq!(next_body["diagnostics"]["previous_message_id"], id);
            }
            // An invalid native JSON answer cannot replace a successful baseline.
            let previous = provider.cache_comparison().unwrap();
            let body = provider.build_native_request(&request, &prepared, false, Some(&previous)).unwrap();
            let invalid = serde_json::from_value(json!({"id":"msg_json_invalid","content":[],"stop_reason":"end_turn"})).unwrap();
            assert!(provider.finish_native_response(invalid, &request.model, &body, Some(&previous), None).is_err());
            assert_eq!(provider.cache_comparison().unwrap().response_id.as_deref(), Some("msg_json_second"));
        }).await;
    }

    #[tokio::test]
    async fn diagnostics_follow_completed_native_message_and_trusted_scope() {
        let provider = AnthropicProvider::new("native-diagnostic-fixture-key");
        assert!(provider.cache_comparison().is_none());
        crate::prompt_cache::scope("native-diag-workspace", "owner", "main", async {
            let comparison = provider.cache_comparison().unwrap();
            assert!(comparison.response_id.is_none());
            let request = super::super::history_test_support::request(vec![ChatMessage::user("hello")]);
            let prepared = crate::attachments::prepare_messages_for_provider(
                provider.name(), &provider.capabilities(), &request.messages).unwrap();
            for stream in [false, true] {
                let body = provider.build_native_request(&request, &prepared, stream, Some(&comparison)).unwrap();
                assert_eq!(body["diagnostics"], json!({"previous_message_id":null}));
                assert!(body.get("previous_response_id").is_none());
                assert_eq!(body["messages"][0]["role"], "user");
            }
            let events = [
                json!({"type":"message_start","message":{"id":"msg_completed_cache_fixture","model":"fixture","diagnostics":{"cache_miss_reason":null}}}),
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"answer"}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
                json!({"type":"message_stop"}),
            ];
            let bytes = events.iter().map(|e| format!("data: {e}\n\n")).collect::<String>();
            let stream = futures_util::stream::iter(vec![Ok(bytes::Bytes::from(bytes))]);
            let chunks = AnthropicProvider::decode_stream_with_replay(
                Box::pin(stream), None, None, Some(comparison)).collect::<Vec<_>>().await
                .into_iter().collect::<Result<Vec<_>>>().unwrap();
            let mut usage = TokenUsage::default();
            for chunk in chunks {
                if let Some(snapshot) = chunk.usage {
                    usage.update(&snapshot);
                }
            }
            assert_eq!(usage.prompt_cache_diagnostics, Some(json!({"protocol":"anthropic_messages", "previous_message_id":null, "response":{"cache_miss_reason":null}})));
            assert_eq!(usage.output_tokens, Some(1));
            let stored = serde_json::to_string(&usage).unwrap();
            let loaded: TokenUsage = serde_json::from_str(&stored).unwrap();
            assert_eq!(loaded.prompt_cache_diagnostics, usage.prompt_cache_diagnostics);
            let next = AnthropicProvider::new("native-diagnostic-fixture-key").cache_comparison().unwrap();
            assert_eq!(next.response_id.as_deref(), Some("msg_completed_cache_fixture"));
            let body = provider.build_native_request(&request, &prepared, false, Some(&next)).unwrap();
            assert_eq!(body["diagnostics"]["previous_message_id"], "msg_completed_cache_fixture");
            assert!(AnthropicProvider::new("other-key").cache_comparison().unwrap().response_id.is_none());
            assert!(AnthropicProvider::with_base_url("native-diagnostic-fixture-key", "https://proxy.example").cache_comparison().is_none());
            for (workspace, owner, purpose) in [
                ("native-diag-workspace", "child", "main"),
                ("native-diag-workspace", "owner", "preflight"),
                ("native-diag-workspace", "owner", "compaction"),
                ("other-workspace", "owner", "main"),
            ] {
                crate::prompt_cache::scope(workspace, owner, purpose, async {
                    assert!(provider.cache_comparison().unwrap().response_id.is_none());
                }).await;
            }
            // A partial message_start is evidence, but never a new baseline.
            let bytes = bytes::Bytes::from_static(b"data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_partial\"}}\n\n");
            let failed = AnthropicProvider::decode_stream_with_replay(
                Box::pin(futures_util::stream::iter(vec![Ok(bytes)])), None, None,
                provider.cache_comparison()).collect::<Vec<_>>().await;
            assert!(failed.iter().any(Result::is_err));
            assert_eq!(provider.cache_comparison().unwrap().response_id, next.response_id);
        }).await;
    }
}
