use crate::failure::ResponseProtocolError;
use crate::{
    attachments::{
        PreparedAttachmentSource, PreparedProviderMessages, attachment_bytes, attachment_data_url,
        ensure_no_unrendered_attachments, prepare_messages_for_provider_async,
    },
    tools::call::{StreamToolCallAccumulator, StreamToolCallDelta, StreamToolFunctionDelta},
    tools::parse::parse_tool_calls,
    tools::stream::{ChatEventType, IncrementalSseDecoder},
    types::{
        ChatRequest, ChatResponse, InputContentType, InputTypeSupport, ProviderCapabilities,
        ProviderInputCapabilities, ProviderTermination, ProviderTimeoutPolicy, Role, StreamChunk,
        ToolChoice, ToolDefinition,
    },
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

pub(crate) const BASE_URL: &str = "https://api.githubcopilot.com";

pub struct CopilotProvider {
    api_key: String,
    base_url: String,
    timeout_policy: ProviderTimeoutPolicy,
    client: Client,
}

// ── OpenAI-compatible API request types ─────────────────────────────────────

#[derive(Debug, Serialize)]
struct ApiChatRequest {
    model: String,
    messages: Vec<ApiMessage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<ApiToolDefinition>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<ApiToolChoice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parallel_tool_calls: Option<bool>,
    stream: bool,
    #[serde(flatten)]
    generation: crate::generation::Fields,
}

#[derive(Debug, Serialize)]
struct ApiMessage {
    role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<ApiMessageContent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<Vec<ApiToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum ApiMessageContent {
    Text(String),
    Parts(Vec<ApiContentPart>),
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ApiContentPart {
    Text { text: String },
    ImageUrl { image_url: ApiImageUrl },
    File { file: ApiFilePart },
    InputAudio { input_audio: ApiInputAudioPart },
    VideoUrl { video_url: ApiVideoUrl },
}

#[derive(Debug, Serialize)]
struct ApiImageUrl {
    url: String,
}

#[derive(Debug, Serialize)]
struct ApiFilePart {
    #[serde(skip_serializing_if = "Option::is_none")]
    file_data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filename: Option<String>,
}

#[derive(Debug, Serialize)]
struct ApiInputAudioPart {
    data: String,
    format: String,
}

#[derive(Debug, Serialize)]
struct ApiVideoUrl {
    url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiToolDefinition {
    #[serde(rename = "type")]
    kind: String,
    function: ApiToolFunctionDefinition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiToolFunctionDefinition {
    name: String,
    description: String,
    parameters: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum ApiToolChoice {
    Literal(String),
    Tool {
        #[serde(rename = "type")]
        kind: String,
        function: ApiToolChoiceFunction,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiToolChoiceFunction {
    name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiToolCall {
    id: String,
    #[serde(rename = "type")]
    kind: String,
    function: ApiToolCallFunction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiToolCallFunction {
    name: String,
    arguments: String,
}

// ── OpenAI-compatible API response types ────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ApiChatResponse {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    choices: crate::tools::parse::DeferredResponseField<Option<Vec<ApiChoice>>>,
    #[serde(default, rename = "type")]
    event_type: Option<String>,
    #[serde(default)]
    object: Option<String>,
    #[serde(default)]
    error: Option<crate::failure::NativeChatError>,
    #[serde(default)]
    usage: Option<ApiUsage>,
}

#[derive(Debug, Deserialize)]
struct ApiChoice {
    message: ApiResponseMessage,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ApiResponseMessage {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    reasoning: Option<String>,
    #[serde(default)]
    tool_calls: Option<serde_json::Value>,
    #[serde(default)]
    function_call: Option<serde_json::Value>,
}

impl ApiResponseMessage {
    fn effective_content(&self) -> String {
        self.content.clone().unwrap_or_default()
    }
}

type ApiUsage = crate::usage::ChatUsage;

// ── SSE streaming response types ────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct StreamResponse {
    #[serde(default, rename = "type")]
    event_type: ChatEventType,
    #[serde(default)]
    object: Option<crate::tools::stream::ChatStreamObject>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    usage: Option<ApiUsage>,
    #[serde(default)]
    choices: crate::tools::parse::DeferredResponseField<Vec<StreamChoice>>,
    #[serde(default)]
    error: Option<crate::failure::NativeChatError>,
}

#[derive(Debug, Deserialize)]
struct StreamChoice {
    #[serde(default)]
    delta: StreamDelta,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct StreamDelta {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    reasoning_content: Option<String>,
    #[serde(default)]
    reasoning: Option<String>,
    #[serde(default)]
    tool_calls: Option<Vec<StreamToolCallDelta>>,
    #[serde(default)]
    function_call: Option<StreamToolFunctionDelta>,
}

impl StreamDelta {
    fn has_payload(&self) -> bool {
        self.content
            .as_deref()
            .is_some_and(|value| !value.is_empty())
            || self
                .reasoning_content
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            || self
                .reasoning
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            || self
                .tool_calls
                .as_ref()
                .is_some_and(|calls| calls.iter().any(StreamToolCallDelta::has_payload))
            || self
                .function_call
                .as_ref()
                .is_some_and(StreamToolFunctionDelta::has_payload)
    }
}

// ── List models response types ─────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ModelsListResponse {
    data: Vec<ApiModelEntry>,
}

#[derive(Debug, Deserialize)]
struct ApiModelEntry {
    id: String,
    #[serde(default)]
    created: Option<i64>,
    #[serde(default)]
    owned_by: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_endpoints")]
    supported_endpoints: Option<serde_json::Value>,
    #[serde(default)]
    capabilities: serde_json::Value,
}

// Preserve missing versus explicit null: only absence has the CAPI default.
fn deserialize_present_endpoints<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error> {
    Ok(Some(serde::Deserialize::deserialize(d)?))
}

// ── Implementation ──────────────────────────────────────────────────────────

impl CopilotProvider {
    fn build_chat_request(
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
    ) -> Result<ApiChatRequest> {
        let generation = crate::generation::chat_fields("copilot", request)?;
        Ok(ApiChatRequest {
            generation,
            model: request.model.clone(),
            messages,
            temperature: None,
            max_tokens: None,
            tools: request
                .tools
                .as_ref()
                .map(|tools| Self::convert_tools(tools)),
            tool_choice: request.tool_choice.clone().map(Self::convert_tool_choice),
            parallel_tool_calls: request.parallel_tool_calls,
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

    pub fn with_base_url_and_timeout_policy(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            timeout_policy,
            client: crate::http::build_client(timeout_policy),
        }
    }

    fn audio_format_from_mime(mime: &str) -> String {
        let normalized = mime
            .split(';')
            .next()
            .unwrap_or(mime)
            .trim()
            .to_ascii_lowercase();
        let subtype = normalized
            .split('/')
            .nth(1)
            .unwrap_or(normalized.as_str())
            .trim();
        match subtype {
            "x-wav" => "wav".to_owned(),
            "mpga" => "mp3".to_owned(),
            "x-m4a" => "m4a".to_owned(),
            "x-aiff" => "aiff".to_owned(),
            other => other.to_owned(),
        }
    }

    fn looks_like_url(value: &str) -> bool {
        let value = value.trim().to_ascii_lowercase();
        value.starts_with("http://") || value.starts_with("https://") || value.starts_with("data:")
    }

    fn media_url_or_data_url(
        attachment: &crate::attachments::PreparedAttachment,
    ) -> Result<String> {
        match &attachment.source {
            PreparedAttachmentSource::Reference { reference } => Ok(reference.clone()),
            _ => attachment_data_url(attachment),
        }
    }

    fn build_file_part(
        attachment: &crate::attachments::PreparedAttachment,
    ) -> Result<ApiContentPart> {
        let file = match &attachment.source {
            PreparedAttachmentSource::Reference { reference } => {
                if Self::looks_like_url(reference.as_str()) {
                    ApiFilePart {
                        file_data: Some(reference.clone()),
                        file_id: None,
                        filename: Some(attachment.name.clone()),
                    }
                } else {
                    ApiFilePart {
                        file_data: None,
                        file_id: Some(reference.clone()),
                        filename: None,
                    }
                }
            }
            _ => ApiFilePart {
                file_data: Some(attachment_data_url(attachment)?),
                file_id: None,
                filename: Some(attachment.name.clone()),
            },
        };
        Ok(ApiContentPart::File { file })
    }

    fn convert_messages(prepared: &PreparedProviderMessages) -> Result<Vec<ApiMessage>> {
        prepared
            .messages
            .iter()
            .enumerate()
            .map(|(message_index, m)| {
                let attachments = prepared
                    .attachments_for_message(message_index)
                    .collect::<Vec<_>>();
                let content = if attachments.is_empty() {
                    if m.content.is_empty() && m.tool_calls.is_some() {
                        None
                    } else {
                        Some(ApiMessageContent::Text(m.content.clone()))
                    }
                } else {
                    let mut parts = Vec::new();
                    if !m.content.is_empty() {
                        parts.push(ApiContentPart::Text {
                            text: m.content.clone(),
                        });
                    }
                    for attachment in attachments {
                        match attachment.kind {
                            InputContentType::Image => {
                                parts.push(ApiContentPart::ImageUrl {
                                    image_url: ApiImageUrl {
                                        url: Self::media_url_or_data_url(attachment)?,
                                    },
                                });
                            }
                            InputContentType::File => {
                                parts.push(Self::build_file_part(attachment)?);
                            }
                            InputContentType::Audio => {
                                parts.push(ApiContentPart::InputAudio {
                                    input_audio: ApiInputAudioPart {
                                        data: BASE64.encode(attachment_bytes(attachment)?),
                                        format: Self::audio_format_from_mime(
                                            attachment.mime_type.as_str(),
                                        ),
                                    },
                                });
                            }
                            InputContentType::Video => {
                                parts.push(ApiContentPart::VideoUrl {
                                    video_url: ApiVideoUrl {
                                        url: Self::media_url_or_data_url(attachment)?,
                                    },
                                });
                            }
                            _ => {
                                return Err(anyhow!(
                                    "provider `copilot` does not support {:?} attachments in chat/completions yet",
                                    attachment.kind
                                ));
                            }
                        }
                    }
                    Some(ApiMessageContent::Parts(parts))
                };

                Ok(ApiMessage {
                    role: match m.role {
                        Role::System => "system".into(),
                        Role::User => "user".into(),
                        Role::Assistant => "assistant".into(),
                        Role::Tool => "tool".into(),
                    },
                    content,
                    reasoning_content: (m.role == Role::Assistant)
                        .then(|| m.reasoning_content.clone())
                        .flatten(),
                    tool_calls: m.tool_calls.as_ref().map(|tool_calls| {
                        tool_calls
                            .iter()
                            .map(|call| ApiToolCall {
                                id: call.id.clone(),
                                kind: "function".to_owned(),
                                function: ApiToolCallFunction {
                                    name: call.name.clone(),
                                    arguments: call.arguments.clone(),
                                },
                            })
                            .collect()
                    }),
                    tool_call_id: m.tool_call_id.clone(),
                    name: m.name.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()
    }

    fn convert_tools(tools: &[ToolDefinition]) -> Vec<ApiToolDefinition> {
        tools
            .iter()
            .map(|tool| ApiToolDefinition {
                kind: "function".to_owned(),
                function: ApiToolFunctionDefinition {
                    name: tool.name.clone(),
                    description: tool.description.clone(),
                    parameters: tool.parameters.clone(),
                },
            })
            .collect()
    }

    fn convert_tool_choice(choice: ToolChoice) -> ApiToolChoice {
        match choice {
            ToolChoice::Auto => ApiToolChoice::Literal("auto".to_owned()),
            ToolChoice::None => ApiToolChoice::Literal("none".to_owned()),
            ToolChoice::Required => ApiToolChoice::Literal("required".to_owned()),
            ToolChoice::Tool { name } => ApiToolChoice::Tool {
                kind: "function".to_owned(),
                function: ApiToolChoiceFunction { name },
            },
        }
    }

    fn chat_completions_url(&self) -> String {
        format!("{}/chat/completions", self.base_url)
    }

    fn models_url(&self) -> String {
        format!("{}/models", self.base_url)
    }

    async fn api_error(response: reqwest::Response) -> anyhow::Error {
        crate::http::provider_api_error(response, "Copilot").await
    }
}

// The same decoder is used by HTTP transport and in-memory regression fixtures.
impl CopilotProvider {
    pub(super) fn decode_stream(
        byte_stream: BoxStream<'static, Result<bytes::Bytes>>,
    ) -> BoxStream<'static, Result<StreamChunk>> {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<StreamChunk>>(64);

        tokio::spawn(async move {
            let mut decoder = IncrementalSseDecoder::default();
            let mut tool_call_accumulator = StreamToolCallAccumulator::default();
            let mut terminal_reason = None;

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
                    if let Err(error) = frame.validate_json_event(Some("chat.completion.chunk")) {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                    let data = frame.data.as_str();

                    if data.trim() == "[DONE]" {
                        let terminal = terminal_reason
                            .take()
                            .map(StreamChunk::final_chunk_with)
                            .ok_or_else(|| {
                                crate::failure::ProviderStreamIncomplete::DoneWithoutFinishReason
                                    .into()
                            });
                        let _ = tx.send(terminal).await;
                        return;
                    }

                    match serde_json::from_str::<StreamResponse>(data) {
                        Ok(resp) => {
                            if let Err(error) = frame.require_chat_error_payload(
                                resp.event_type,
                                resp.object,
                                resp.error.is_some(),
                            ) {
                                let _ = tx.send(Err(error)).await;
                                return;
                            }
                            if resp.usage.is_some() || resp.id.is_some() {
                                let usage = resp
                                    .usage
                                    .map(|u| u.normalized())
                                    .unwrap_or_default()
                                    .with_native_id(resp.id.as_deref())
                                    .with_reported_model(resp.model.as_deref());
                                if tx.send(Ok(StreamChunk::usage(usage))).await.is_err() {
                                    return;
                                }
                            }
                            if let Some(error) = resp.error {
                                let _ = tx.send(Err(error.into_error())).await;
                                return;
                            }
                            let choices = match resp.choices.decode() {
                                Ok(choices) => choices,
                                Err(error) => {
                                    let _ = tx.send(Err(error)).await;
                                    return;
                                }
                            };
                            if terminal_reason.is_some()
                                && choices.iter().any(|choice| choice.delta.has_payload())
                            {
                                let _ = tx
                                    .send(Err(ResponseProtocolError(
                                        "provider sent payload after finish_reason",
                                    )
                                    .into()))
                                    .await;
                                return;
                            }
                            for choice in choices {
                                if terminal_reason.is_some() {
                                    if choice.finish_reason.as_deref().is_some_and(|reason| {
                                        Some(ProviderTermination::from_openai_reason(reason))
                                            != terminal_reason
                                    }) {
                                        let _ = tx
                                            .send(Err(ResponseProtocolError(
                                                "provider changed finish_reason after completion",
                                            )
                                            .into()))
                                            .await;
                                        return;
                                    }
                                    if choice.delta.has_payload() {
                                        let _ = tx
                                            .send(Err(ResponseProtocolError(
                                                "provider sent payload after finish_reason",
                                            )
                                            .into()))
                                            .await;
                                        return;
                                    }
                                    continue;
                                }
                                if let Some(reasoning) =
                                    choice.delta.reasoning_content.or(choice.delta.reasoning)
                                {
                                    if !reasoning.is_empty() {
                                        if tx
                                            .send(Ok(StreamChunk::reasoning(reasoning)))
                                            .await
                                            .is_err()
                                        {
                                            return;
                                        }
                                    }
                                }
                                if let Some(content) = choice.delta.content {
                                    if !content.is_empty() {
                                        if tx.send(Ok(StreamChunk::delta(content))).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                if let Some(tool_calls) = choice.delta.tool_calls {
                                    tool_call_accumulator.ingest(tool_calls);
                                }
                                if let Some(function_call) = choice.delta.function_call {
                                    tool_call_accumulator.ingest(vec![StreamToolCallDelta {
                                        index: Some(0),
                                        id: None,
                                        function: Some(function_call),
                                        name: None,
                                        arguments: None,
                                    }]);
                                }
                                if let Some(reason) = choice.finish_reason {
                                    let termination =
                                        ProviderTermination::from_openai_reason(&reason);
                                    let tool_calls = match tool_call_accumulator.take_tool_calls() {
                                        Ok(calls) => calls,
                                        Err(error) => {
                                            if tx.send(Err(error)).await.is_err() {
                                                return;
                                            }
                                            return;
                                        }
                                    };
                                    if !tool_calls.is_empty() {
                                        if tx
                                            .send(Ok(StreamChunk::tool_calls(tool_calls)))
                                            .await
                                            .is_err()
                                        {
                                            return;
                                        }
                                    }
                                    terminal_reason = Some(termination);
                                }
                            }
                        }
                        Err(_) => {
                            if tx
                                .send(Err(
                                    ResponseProtocolError("malformed Copilot SSE frame").into()
                                ))
                                .await
                                .is_err()
                            {
                                return;
                            }
                            return;
                        }
                    }
                }
            }

            let terminal = match decoder.finish() {
                Err(error) => Err(error),
                Ok(_) => {
                    Err(crate::failure::ProviderStreamIncomplete::EofWithoutTerminalMarker.into())
                }
            };
            let _ = tx.send(terminal).await;
        });

        let chunk_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        Box::pin(chunk_stream)
    }
}

#[async_trait]
impl crate::traits::Provider for CopilotProvider {
    fn keeps_tools_when_disabled(&self, _model: &str) -> bool {
        self.base_url == BASE_URL
    }

    fn usage_api(&self) -> &'static str {
        "chat_completions"
    }
    fn usage_route(&self) -> Option<String> {
        crate::usage::route(&self.base_url, "/chat/completions")
    }

    fn name(&self) -> &str {
        "copilot"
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
                file: InputTypeSupport::disabled(),
                image: InputTypeSupport {
                    native: true,
                    file_upload: false,
                    data_url_inline: true,
                    text_fallback: false,
                },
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
        let api_request =
            Self::build_chat_request(&request, Self::convert_messages(&prepared)?, false)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
            .header("Editor-Version", "pioneer/0.1.0")
            .json(&api_request);
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let api_response: ApiChatResponse = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;
        let usage = api_response
            .usage
            .map(|u| u.normalized())
            .unwrap_or_default()
            .with_native_id(api_response.id.as_deref())
            .with_reported_model(api_response.model.as_deref());

        let choice = crate::failure::buffered_chat_choices(
            api_response.event_type.as_deref(),
            api_response.object.as_deref(),
            api_response.error,
            api_response.choices,
        )
        .map_err(|error| crate::usage::with_error_usage(error, &usage))?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("no response from Copilot"))?;
        let termination = choice
            .finish_reason
            .as_deref()
            .map(ProviderTermination::from_openai_reason)
            .unwrap_or_else(|| ProviderTermination::Unknown("missing_finish_reason".to_owned()));
        let message = choice.message;
        let text = message.effective_content();
        let tool_calls =
            parse_tool_calls(message.tool_calls.as_ref(), message.function_call.as_ref())
                .map_err(|error| crate::usage::with_error_usage(error, &usage))?;
        let reasoning_content = message.reasoning_content.or(message.reasoning);

        if text.is_empty()
            && tool_calls.is_empty()
            && reasoning_content.as_deref().unwrap_or_default().is_empty()
        {
            return Err(anyhow!("no response from Copilot"));
        }

        Ok(ChatResponse {
            messages: Vec::new(),
            text,
            usage: Some(usage),
            termination,
            reasoning_content,
            tool_calls,
            provider_replay_state: None,
        })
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
        let api_request =
            Self::build_chat_request(&request, Self::convert_messages(&prepared)?, true)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
            .header("Editor-Version", "pioneer/0.1.0")
            .json(&api_request);
        let response =
            crate::http::send_stream_request(request_builder, self.timeout_policy).await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let byte_stream = crate::http::bounded_response_stream(
            response,
            crate::types::ProviderResponseLimits::default().max_transport_bytes,
            "provider_stream",
        );

        Ok(Self::decode_stream(byte_stream))
    }

    async fn list_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request_builder = self
            .client
            .get(self.models_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
            .header("Editor-Version", "pioneer/0.1.0");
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
            .map(|m| ProviderModelInfo {
                service_modes: None,
                context_authority: None,
                context_tiers: None,
                id: m.id.clone(),
                name: None,
                description: None,
                created: m.created,
                provider: "copilot".to_owned(),
                owned_by: m.owned_by.or(Some("github".to_owned())),
                limits: ProviderModelLimits::default(),
                capabilities: ProviderModelCapabilities {
                    chat: match m.capabilities["type"].as_str() {
                        Some("embeddings" | "completion") => Some(false),
                        _ => match m.supported_endpoints.as_ref() {
                            Some(endpoints) => crate::catalog::tool_support_from_marker_list(
                                endpoints,
                                "/chat/completions",
                            ),
                            None => {
                                (m.capabilities["type"].as_str() == Some("chat")).then_some(true)
                            }
                        },
                    },
                    ..Default::default()
                },
                transcription: None,
                pricing: None,
                active: Some(true),
                family: None,
                lifecycle_status: None,
            })
            .collect())
    }

    async fn warmup(&self) -> Result<crate::ProviderWarmupOutcome> {
        self.list_models().await?;
        Ok(crate::ProviderWarmupOutcome::Completed)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn actual_chat_bodies_apply_generation_rules_and_reject_unknown_chosen_controls() {
        let mut request = crate::generation::test_request("gpt-5.4");
        request.reasoning = Some(crate::types::ReasoningConfig::Disabled);
        for stream in [false, true] {
            assert!(
                CopilotProvider::build_chat_request(&request, vec![], stream).is_err(),
                "direct OpenAI documentation does not verify private Copilot reasoning controls"
            );
        }
        request.model = "unverified-private-model".into();
        assert!(CopilotProvider::build_chat_request(&request, vec![], false).is_err());
        request.reasoning = None;
        let body = serde_json::to_value(
            CopilotProvider::build_chat_request(&request, vec![], true).unwrap(),
        )
        .unwrap();
        assert_eq!(body["max_tokens"], 1024);
        assert!(body.get("reasoning_effort").is_none());
    }
    use super::*;
    use crate::attachments::prepare_messages_for_provider;
    use crate::traits::Provider;
    use crate::types::ChatMessage;

    #[test]
    fn creates_with_api_key() {
        let provider = CopilotProvider::new("ghu_test_token");
        assert_eq!(provider.api_key, "ghu_test_token");
    }

    #[test]
    fn custom_gateway_prefix_routes_chat_and_models() {
        let provider = CopilotProvider::with_base_url_and_timeout_policy(
            "key",
            "http://localhost:8080/team/",
            ProviderTimeoutPolicy::default(),
        );
        assert_eq!(
            provider.chat_completions_url(),
            "http://localhost:8080/team/chat/completions"
        );
        assert_eq!(provider.models_url(), "http://localhost:8080/team/models");
    }

    #[test]
    fn convert_messages_maps_roles() {
        let mut assistant = ChatMessage::assistant("Hi!");
        assistant.reasoning_content = Some("signed reasoning".to_owned());
        let messages = vec![
            ChatMessage::system("Be helpful"),
            ChatMessage::user("Hello"),
            assistant,
        ];

        let provider = CopilotProvider::new("key");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = CopilotProvider::convert_messages(&prepared).unwrap();

        assert_eq!(api_messages.len(), 3);
        assert_eq!(api_messages[0].role, "system");
        assert_eq!(api_messages[1].role, "user");
        assert_eq!(api_messages[2].role, "assistant");
        assert_eq!(
            api_messages[2].reasoning_content.as_deref(),
            Some("signed reasoning")
        );
    }

    #[test]
    fn provider_defaults_preserve_identity_capabilities_and_chat_url() {
        let provider = CopilotProvider::new("key");

        assert_eq!(provider.name(), "copilot");

        let caps = provider.capabilities();
        assert!(caps.streaming);
        assert!(caps.vision);

        assert_eq!(
            provider.chat_completions_url(),
            "https://api.githubcopilot.com/chat/completions"
        );
    }
}

#[cfg(test)]
mod wire_contract_tests {
    use super::*;
    type WireProvider = CopilotProvider;
    fn wire_provider() -> WireProvider {
        WireProvider::new("fixture")
    }
    include!("wire_tests/chat.rs");
}

#[cfg(test)]
mod html_preview_contract_tests {
    use super::*;
    use crate::ChatMessage;
    use crate::attachments::prepare_messages_for_provider_async;
    use crate::attachments::regression::{html_preview_fixture, scoped};
    use crate::traits::Provider;
    #[tokio::test]
    async fn html_preview_parallel_results_budget_wire_and_replay() {
        let provider = CopilotProvider::new("fixture-key");
        let (state, canonical) = html_preview_fixture("copilot", "openai-completions");
        let before = serde_json::to_value(&canonical.messages).unwrap();
        for replay in [false, true] {
            let mut request = canonical.clone();
            if replay {
                request
                    .messages
                    .push(ChatMessage::user("Explain the six captures"));
            }
            let budget = scoped(state.clone(), provider.prepare_input_budget(request))
                .await
                .unwrap();
            assert_eq!(budget.media.len(), 6);
            assert!(budget.media.iter().all(|media| media.message == 3));
            assert_eq!(
                budget
                    .media
                    .iter()
                    .map(|media| media.part)
                    .collect::<Vec<_>>(),
                vec![1, 3, 5, 7, 9, 11]
            );
            let mut prepared = scoped(
                state.clone(),
                prepare_messages_for_provider_async(
                    provider.name(),
                    &budget.request.model,
                    &provider.capabilities(),
                    &budget.request.messages,
                ),
            )
            .await
            .unwrap();
            crate::tools::policy::prepare_history(provider.name(), &mut prepared.messages).unwrap();
            assert_eq!(prepared.attachments.len(), 6);
            for (attachment, (appearance, width)) in prepared.attachments.iter().zip([
                ("light", 360),
                ("light", 768),
                ("light", 1024),
                ("dark", 360),
                ("dark", 768),
                ("dark", 1024),
            ]) {
                assert_eq!(attachment.message_index, 3);
                assert_eq!(
                    attachment
                        .artifact
                        .as_ref()
                        .unwrap()
                        .artifact_version_id
                        .as_deref(),
                    Some(format!("version-{appearance}-{width}").as_str())
                );
            }
            let wire = serde_json::to_value(CopilotProvider::convert_messages(&prepared).unwrap())
                .unwrap();
            assert_eq!(wire[0]["role"], "assistant");
            assert_eq!(wire[1]["role"], "tool");
            assert_eq!(wire[2]["role"], "tool");
            assert_eq!(wire[3]["role"], "user");
            let paired = [
                wire[1]["tool_call_id"].as_str().unwrap(),
                wire[2]["tool_call_id"].as_str().unwrap(),
            ];
            assert!(paired.contains(&"preview-call") && paired.contains(&"echo-call"));
            let preview = wire
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["tool_call_id"] == "preview-call")
                .unwrap();
            assert!(
                preview["content"]
                    .as_str()
                    .unwrap()
                    .contains("resource load error")
            );
            let parts = wire[3]["content"].as_array().unwrap();
            assert_eq!(parts.iter().filter(|p| p["type"] == "image_url").count(), 6);
            assert!(parts.iter().filter(|p| p["type"] == "image_url").all(|p| {
                p["image_url"]["url"]
                    .as_str()
                    .unwrap()
                    .starts_with("data:image/png;base64,")
            }));
            let caption = parts[0]["text"].as_str().unwrap();
            for appearance in ["light", "dark"] {
                for width in [360, 768, 1024] {
                    assert!(caption.contains(&format!("{appearance}, {width} CSS px")));
                }
            }
        }
        assert_eq!(serde_json::to_value(&canonical.messages).unwrap(), before);
        let (unsupported, request) = html_preview_fixture("copilot", "unsupported-endpoint");
        assert!(
            scoped(unsupported, provider.prepare_input_budget(request))
                .await
                .is_err()
        );
    }
}
