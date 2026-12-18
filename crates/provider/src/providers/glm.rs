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
        ChatRequest, ChatResponse, InputContentType, ProviderCapabilities,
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

pub(crate) const DEFAULT_BASE_URL: &str = "https://open.bigmodel.cn/api/paas/v4";
pub(crate) const GLOBAL_BASE_URL: &str = "https://api.z.ai/api/paas/v4";
pub(crate) const CN_CODING_BASE_URL: &str = "https://open.bigmodel.cn/api/coding/paas/v4";
pub(crate) const GLOBAL_CODING_BASE_URL: &str = "https://api.z.ai/api/coding/paas/v4";

pub struct GlmProvider {
    profile: &'static str,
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
    request_id: Option<String>,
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
    request_id: Option<String>,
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
}

// ── Implementation ──────────────────────────────────────────────────────────

impl GlmProvider {
    #[cfg(test)]
    fn build_chat_request_with_catalog(
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
        catalog: Option<&crate::catalog::ModelCatalog>,
    ) -> Result<ApiChatRequest> {
        Self::build_profile_chat_request_with_catalog("glm", request, messages, stream, catalog)
    }

    fn build_profile_chat_request(
        &self,
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
    ) -> Result<ApiChatRequest> {
        Self::build_profile_chat_request_with_catalog(
            self.profile,
            request,
            messages,
            stream,
            crate::catalog::model_catalog().ok().as_deref(),
        )
    }

    fn build_profile_chat_request_with_catalog(
        profile: &str,
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
        catalog: Option<&crate::catalog::ModelCatalog>,
    ) -> Result<ApiChatRequest> {
        let generation = crate::generation::chat_fields_from_catalog(catalog, profile, request)?;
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
        Self::with_base_url_and_timeout_policy(api_key, DEFAULT_BASE_URL, timeout_policy)
    }

    pub fn with_base_url(api_key: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self::with_base_url_and_timeout_policy(api_key, base_url, ProviderTimeoutPolicy::default())
    }

    pub fn with_base_url_and_timeout_policy(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        Self {
            profile: "glm",
            api_key: api_key.into(),
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            timeout_policy,
            client: crate::http::build_client(timeout_policy),
        }
    }

    pub(crate) fn with_profile(mut self, profile: &'static str) -> Self {
        self.profile = profile;
        self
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
                                    "provider `glm` does not support {:?} attachments in chat/completions yet",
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
        crate::http::provider_api_error(response, "GLM").await
    }
}

// The same decoder is used by HTTP transport and in-memory regression fixtures.
impl GlmProvider {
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
                            if resp.usage.is_some()
                                || resp.id.is_some()
                                || resp.request_id.is_some()
                            {
                                let usage = resp
                                    .usage
                                    .map(|u| u.normalized())
                                    .unwrap_or_default()
                                    .with_native_id(resp.id.as_deref())
                                    .with_request_id(resp.request_id.as_deref())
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
                                .send(Err(ResponseProtocolError("malformed GLM SSE frame").into()))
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
impl crate::traits::Provider for GlmProvider {
    fn usage_api(&self) -> &'static str {
        "chat_completions"
    }
    fn usage_route(&self) -> Option<String> {
        crate::usage::route(&self.base_url, "/chat/completions")
    }

    fn name(&self) -> &str {
        self.profile
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            streaming: true,
            vision: false,
            tool_calling: true,
            decision: true,
            embeddings: false,
            transcription: false,
            input_types: ProviderInputCapabilities::disabled_for_all_file_types(),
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
            self.build_profile_chat_request(&request, Self::convert_messages(&prepared)?, false)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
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
            .with_request_id(api_response.request_id.as_deref())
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
        .ok_or_else(|| anyhow!("no response from GLM"))?;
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
            return Err(anyhow!("no response from GLM"));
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
            self.build_profile_chat_request(&request, Self::convert_messages(&prepared)?, true)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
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

    async fn list_image_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request = self
            .client
            .get(self.models_url())
            .bearer_auth(&self.api_key);
        let mut models =
            crate::image_generation::list(request, self.timeout_policy, self.name(), false).await?;
        crate::media::limit_references(&mut models, 0);
        Ok(models)
    }

    fn image_usage_profile(&self, _image_count: usize) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "image_generation".into(),
            api_version: None,
            route: crate::usage::route(&self.base_url, "/images/generations"),
        }
    }

    fn supports_image_generation(&self) -> bool {
        true
    }

    async fn generate_image(
        &self,
        request: crate::ImageGenerationRequest,
    ) -> Result<crate::GenerationResult<crate::ImageGenerationResponse>> {
        anyhow::ensure!(
            request.images.is_empty(),
            "GLM Images accepts text prompts only"
        );
        let body = serde_json::json!({"model":request.model.id,"prompt":request.prompt,"n":1});
        let request = self
            .client
            .post(format!("{}/images/generations", self.base_url))
            .bearer_auth(&self.api_key)
            .json(&body);
        crate::image_generation::send(request, self.timeout_policy, self.name()).await
    }

    async fn list_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request_builder = self
            .client
            .get(self.models_url())
            .header("Authorization", format!("Bearer {}", self.api_key));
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
                provider: self.name().to_owned(),
                owned_by: m.owned_by,
                limits: ProviderModelLimits::default(),
                capabilities: ProviderModelCapabilities::default(),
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
    use crate::types::{ReasoningConfig, ReasoningEffort};
    #[test]
    fn saved_and_fresh_glm_53_discovery_controls_reach_normal_and_stream_bodies() {
        for fresh in [false, true] {
            let catalog = crate::generation::test_catalog(fresh);
            // The saved Pi snapshot contains the global coding profile. Fresh
            // generation also includes the distinct standard and CN profiles.
            let profiles: &[&str] = if fresh {
                &["glm", "zai", "glm-coding", "zai-coding"]
            } else {
                &["zai-coding"]
            };
            for profile in profiles {
                let discovered = crate::generation::test_discovery(&catalog, profile, "glm-5.3");
                for effort in [
                    ReasoningEffort::Low,
                    ReasoningEffort::High,
                    ReasoningEffort::Max,
                ] {
                    assert!(
                        discovered
                            .capabilities
                            .reasoning
                            .as_ref()
                            .unwrap()
                            .effort_options
                            .contains(&effort.as_str().into())
                    );
                    let mut request = crate::generation::test_request("glm-5.3");
                    request.reasoning = Some(ReasoningConfig::Effort(effort));
                    for stream in [false, true] {
                        let body = serde_json::to_value(
                            GlmProvider::build_profile_chat_request_with_catalog(
                                profile,
                                &request,
                                vec![],
                                stream,
                                Some(&catalog),
                            )
                            .unwrap(),
                        )
                        .unwrap();
                        assert_eq!(body["reasoning_effort"], effort.as_str());
                        assert_eq!(body["thinking"]["type"], "enabled");
                        assert_eq!(body["max_tokens"], 1024);
                    }
                }
                for off in [
                    ReasoningConfig::Disabled,
                    ReasoningConfig::Effort(ReasoningEffort::None),
                ] {
                    let mut request = crate::generation::test_request("glm-5.3");
                    request.reasoning = Some(off);
                    for stream in [false, true] {
                        assert!(
                            GlmProvider::build_profile_chat_request_with_catalog(
                                profile,
                                &request,
                                vec![],
                                stream,
                                Some(&catalog)
                            )
                            .is_err()
                        );
                    }
                }
                let mut request = crate::generation::test_request("glm-5.2");
                request.reasoning = Some(ReasoningConfig::Effort(ReasoningEffort::Low));
                for stream in [false, true] {
                    assert!(
                        GlmProvider::build_profile_chat_request_with_catalog(
                            profile,
                            &request,
                            vec![],
                            stream,
                            Some(&catalog)
                        )
                        .is_err()
                    );
                }
            }
        }
    }

    #[test]
    fn distinct_glm_profiles_use_their_own_updated_source_limits() {
        use crate::catalog::generator::{SOURCE_URLS, SourceSnapshot, generate};
        let mut source: SourceSnapshot =
            serde_json::from_str(include_str!("../../tests/fixtures/catalog/sources.json"))
                .unwrap();
        let profiles = [
            ("glm", "zhipuai", 512),
            ("zai", "zai", 2048),
            ("glm-coding", "zhipuai-coding-plan", 4096),
            ("zai-coding", "zai-coding-plan", 8192),
        ];
        for (_, upstream, limit) in profiles {
            source.sources.get_mut(SOURCE_URLS[0]).unwrap().body[upstream]["models"]["glm-5.3"]["limit"]
                ["output"] = serde_json::json!(limit);
        }
        let generated = generate(&source, true).unwrap();
        let catalog = crate::catalog::ModelCatalog::parse(
            &serde_json::to_string(&generated.models).unwrap(),
            &serde_json::to_string(&generated.provenance).unwrap(),
        )
        .unwrap();
        for (profile, _, limit) in profiles {
            let mut request = crate::generation::test_request("glm-5.3");
            request.reasoning = Some(ReasoningConfig::Effort(ReasoningEffort::Low));
            request.max_tokens = Some(limit);
            for stream in [false, true] {
                let body = serde_json::to_value(
                    GlmProvider::build_profile_chat_request_with_catalog(
                        profile,
                        &request,
                        vec![],
                        stream,
                        Some(&catalog),
                    )
                    .unwrap(),
                )
                .unwrap();
                assert_eq!(body["max_tokens"], limit);
                assert_eq!(body["reasoning_effort"], "low");
                assert_eq!(body["thinking"]["type"], "enabled");
                let mut oversized = request.clone();
                oversized.max_tokens = Some(limit + 1);
                let error = GlmProvider::build_profile_chat_request_with_catalog(
                    profile,
                    &oversized,
                    vec![],
                    stream,
                    Some(&catalog),
                )
                .unwrap_err();
                assert!(error.to_string().contains("current catalog limit"));
            }
        }
    }

    #[test]
    fn glm_normal_and_streaming_bodies_preserve_default_explicit_off_and_effort() {
        let catalog = crate::generation::test_catalog(true);
        let mut request = crate::generation::test_request("glm-5.2");
        for stream in [false, true] {
            request.reasoning = None;
            let body = serde_json::to_value(
                GlmProvider::build_chat_request_with_catalog(
                    &request,
                    vec![],
                    stream,
                    Some(&catalog),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(body["max_tokens"], 1024);
            assert!(body.get("thinking").is_none());
            request.reasoning = Some(crate::types::ReasoningConfig::Disabled);
            let body = serde_json::to_value(
                GlmProvider::build_chat_request_with_catalog(
                    &request,
                    vec![],
                    stream,
                    Some(&catalog),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(body["thinking"]["type"], "disabled");
            request.reasoning = Some(crate::types::ReasoningConfig::Effort(
                crate::types::ReasoningEffort::Max,
            ));
            let body = serde_json::to_value(
                GlmProvider::build_chat_request_with_catalog(
                    &request,
                    vec![],
                    stream,
                    Some(&catalog),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(body["thinking"]["type"], "enabled");
            assert_eq!(body["reasoning_effort"], "max");
        }
        request.model = "glm-5.3".into();
        request.reasoning = Some(crate::types::ReasoningConfig::Disabled);
        assert!(
            GlmProvider::build_chat_request_with_catalog(&request, vec![], false, Some(&catalog))
                .is_err()
        );
        request.model = "glm-5.9-unknown-family".into();
        assert!(
            GlmProvider::build_chat_request_with_catalog(&request, vec![], false, Some(&catalog))
                .is_err()
        );
        request.model = "glm-4.7".into();
        request.reasoning = Some(crate::types::ReasoningConfig::Effort(
            crate::types::ReasoningEffort::High,
        ));
        assert!(
            GlmProvider::build_chat_request_with_catalog(&request, vec![], false, Some(&catalog))
                .is_err()
        );
    }
    use super::*;
    use crate::attachments::prepare_messages_for_provider;
    use crate::traits::Provider;
    use crate::types::ChatMessage;

    #[test]
    fn region_product_defaults_and_override_keep_profile_identity() {
        for (name, base) in [
            ("glm", DEFAULT_BASE_URL),
            ("zai", GLOBAL_BASE_URL),
            ("glm-coding", CN_CODING_BASE_URL),
            ("zai-coding", GLOBAL_CODING_BASE_URL),
        ] {
            let provider =
                GlmProvider::with_base_url("dummy-key", format!("{base}/")).with_profile(name);
            assert_eq!(provider.name(), name);
            assert_eq!(
                provider.chat_completions_url(),
                format!("{base}/chat/completions")
            );
            assert_eq!(provider.models_url(), format!("{base}/models"));
            let custom =
                GlmProvider::with_base_url("dummy-key", "https://example.test/team/coding/")
                    .with_profile(name);
            assert_eq!(custom.name(), name);
            assert_eq!(
                custom.chat_completions_url(),
                "https://example.test/team/coding/chat/completions"
            );
        }
    }

    #[test]
    fn creates_with_api_key() {
        let provider = GlmProvider::new("glm-test-key");
        assert_eq!(provider.api_key, "glm-test-key");
        assert_eq!(provider.base_url, DEFAULT_BASE_URL);
    }

    #[test]
    fn custom_gateway_prefix_routes_chat_and_models_without_double_slashes() {
        let provider = GlmProvider::with_base_url("key", "http://localhost:8080/team/v4/");
        assert_eq!(
            provider.chat_completions_url(),
            "http://localhost:8080/team/v4/chat/completions"
        );
        assert_eq!(
            provider.models_url(),
            "http://localhost:8080/team/v4/models"
        );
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

        let provider = GlmProvider::new("key");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = GlmProvider::convert_messages(&prepared).unwrap();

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
        let provider = GlmProvider::new("key");

        assert_eq!(provider.name(), "glm");

        let caps = provider.capabilities();
        assert!(caps.streaming);
        assert!(!caps.vision);

        assert_eq!(
            provider.chat_completions_url(),
            "https://open.bigmodel.cn/api/paas/v4/chat/completions"
        );
    }
}

#[cfg(test)]
mod wire_contract_tests {
    use super::*;
    type WireProvider = GlmProvider;
    fn wire_provider() -> WireProvider {
        WireProvider::new("fixture")
    }
    include!("wire_tests/chat.rs");
}
