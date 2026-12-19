#[cfg(test)]
use super::embedding::ordered_vectors;
use super::embedding::validate_input;
use crate::Provider;
use crate::failure::ResponseProtocolError;
use crate::{
    attachments::{
        AttachmentOperationError, AttachmentPipelineConfig, AttachmentTransportKind,
        PreparedAttachmentSource, PreparedProviderMessages, attachment_bytes, attachment_data_url,
        default_attachment_pipeline_config, ensure_no_unrendered_attachments,
        lookup_uploaded_reference_with_artifact_for_authority, model_family_for_model,
        prepare_messages_for_provider_async, runtime, store_uploaded_reference_for_authority,
    },
    tools::call::{StreamToolCallAccumulator, StreamToolCallDelta, StreamToolFunctionDelta},
    tools::parse::parse_tool_calls,
    tools::stream::{ChatEventType, IncrementalSseDecoder},
    types::{
        ChatRequest, ChatResponse, EmbeddingRequest, EmbeddingResponse, InputContentType,
        InputTypeSupport, ProviderCapabilities, ProviderFailureClassification,
        ProviderInputCapabilities, ProviderTermination, ProviderTimeoutPolicy, Role, StreamChunk,
        TokenUsage, ToolChoice, ToolDefinition,
    },
};
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use reqwest::Client;
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use sha2::Digest;

use pioneer_protocol::{
    ProviderFailureClass, ProviderFailureStage, ProviderModelCapabilities, ProviderModelInfo,
    ProviderModelLimits,
};

pub(crate) const BASE_URL: &str = "https://api.openai.com/v1";

#[derive(Clone, Copy)]
pub(crate) struct OpenAiEmbeddingModelDefinition {
    pub(super) id: &'static str,
    pub(super) dimension: usize,
    name: &'static str,
    description: &'static str,
}

const OPENAI_EMBEDDING_MODELS: &[OpenAiEmbeddingModelDefinition] = &[
    OpenAiEmbeddingModelDefinition {
        id: "text-embedding-3-small",
        dimension: 1536,
        name: "Text Embedding 3 Small",
        description: "1536-dimensional embedding model optimized for cost and latency.",
    },
    OpenAiEmbeddingModelDefinition {
        id: "text-embedding-3-large",
        dimension: 3072,
        name: "Text Embedding 3 Large",
        description: "3072-dimensional embedding model optimized for higher retrieval quality.",
    },
    OpenAiEmbeddingModelDefinition {
        id: "text-embedding-ada-002",
        dimension: 1536,
        name: "Text Embedding Ada 002",
        description: "Legacy 1536-dimensional embedding model.",
    },
];

pub(crate) fn embedding_model_definition(
    id: &str,
) -> Option<&'static OpenAiEmbeddingModelDefinition> {
    OPENAI_EMBEDDING_MODELS.iter().find(|model| model.id == id)
}

pub struct OpenAiProvider {
    api_key: String,
    base_url: String,
    authority_fingerprint: String,
    timeout_policy: ProviderTimeoutPolicy,
    client: Client,
}

/// Documented Chat-only input-audio families. Route depends only on model
/// contract, never request attachments, mutable discovery or previous errors.
pub(crate) fn chat_only_audio_model(model: &str) -> bool {
    [
        "gpt-audio",
        "gpt-audio-mini",
        "gpt-4o-audio-preview",
        "gpt-4o-mini-audio-preview",
    ]
    .iter()
    .any(|family| {
        model == *family
            || model
                .strip_prefix(family)
                .and_then(|tail| tail.strip_prefix('-'))
                .is_some_and(|date| {
                    date.len() == 10
                        && date.bytes().enumerate().all(|(i, b)| {
                            if i == 4 || i == 7 {
                                b == b'-'
                            } else {
                                b.is_ascii_digit()
                            }
                        })
                })
    })
}

// ── OpenAI API request types ────────────────────────────────────────────────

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
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<String>,
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_options: Option<serde_json::Value>,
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

// ── OpenAI API response types ───────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ApiChatResponse {
    #[serde(default)]
    service_tier: Option<String>,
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
    /// Reasoning/thinking models may return output in `reasoning_content`.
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
    /// Returns assistant final text content only.
    fn effective_content(&self) -> String {
        self.content.clone().unwrap_or_default()
    }
}

type ApiUsage = crate::usage::ChatUsage;

#[derive(Debug, Serialize)]
struct ApiEmbeddingRequest {
    model: String,
    input: Vec<String>,
    encoding_format: &'static str,
}

type ApiEmbeddingResponse = super::embedding::IndexedEmbeddingResponse;

// ── SSE streaming response types ────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct StreamResponse {
    #[serde(default, rename = "type")]
    event_type: ChatEventType,
    #[serde(default)]
    object: Option<crate::tools::stream::ChatStreamObject>,
    #[serde(default)]
    service_tier: Option<String>,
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
    #[serde(flatten)]
    metadata: crate::decision::ModelMetadata,
    id: String,
    #[serde(default)]
    created: Option<i64>,
    #[serde(default)]
    owned_by: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OpenAiFileUploadResponse {
    id: String,
}

/// Embedding HTTP status must survive the intentionally discarded error body.
#[derive(Debug)]
struct OpenAiEmbeddingHttpFailure(ProviderFailureClassification);
impl OpenAiEmbeddingHttpFailure {
    fn new(status: u16, retry_after_ms: Option<u64>) -> Self {
        let class = if matches!(status, 408 | 425) {
            ProviderFailureClass::NetworkTransient
        } else {
            crate::failure::classify_provider_failure_class(
                "",
                ProviderFailureStage::Connect,
                Some(status),
                None,
            )
        };
        let mut classification = ProviderFailureClassification::new(class);
        classification.http_status = Some(status);
        classification.retry_after_ms = retry_after_ms;
        Self(classification)
    }
}
impl std::fmt::Display for OpenAiEmbeddingHttpFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OpenAI embedding request failed")
    }
}
impl std::error::Error for OpenAiEmbeddingHttpFailure {}

/// Upload failures enter attachment observability before the registry can
/// redact an endpoint override. Keep only classified, safe data here.
#[derive(Debug)]
struct OpenAiFileUploadError {
    classification: ProviderFailureClassification,
}

impl OpenAiFileUploadError {
    fn new(class: ProviderFailureClass, status: Option<u16>, retry_after_ms: Option<u64>) -> Self {
        let mut classification = ProviderFailureClassification::new(class);
        classification.http_status = status;
        classification.retry_after_ms = retry_after_ms;
        Self { classification }
    }

    fn http(status: reqwest::StatusCode, body: &str, retry_after_ms: Option<u64>) -> Self {
        let lower = body.to_ascii_lowercase();
        let code = crate::failure::extract_provider_code(body);
        let class = crate::failure::classify_provider_failure_class(
            lower.as_str(),
            ProviderFailureStage::Connect,
            Some(status.as_u16()),
            code.as_deref(),
        );
        Self::new(
            class,
            Some(status.as_u16()),
            retry_after_ms.or_else(|| crate::failure::extract_retry_after_ms(&lower)),
        )
    }

    fn transport(error: &reqwest::Error) -> Self {
        let status = error.status().map(|status| status.as_u16());
        let class = crate::failure::classify_provider_failure_class(
            "",
            ProviderFailureStage::Connect,
            status,
            None,
        );
        let class = if class == ProviderFailureClass::Unknown {
            ProviderFailureClass::NetworkTransient
        } else {
            class
        };
        Self::new(class, status, None)
    }

    fn response() -> Self {
        Self::new(ProviderFailureClass::Unknown, None, None)
    }
}

impl std::fmt::Display for OpenAiFileUploadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "OpenAI file upload failed ({:?}",
            self.classification.class
        )?;
        if let Some(status) = self.classification.http_status {
            write!(f, ", HTTP {status}")?;
        }
        f.write_str(")")
    }
}

impl std::error::Error for OpenAiFileUploadError {}

// ── Implementation ──────────────────────────────────────────────────────────

impl OpenAiProvider {
    fn responses_adapter(&self) -> super::ResponsesApiCompatibleProvider {
        let mut input_types = <Self as crate::Provider>::capabilities(self).input_types;
        input_types.audio = InputTypeSupport::disabled();
        super::ResponsesApiCompatibleProvider::from_context(
            "openai".into(),
            self.base_url.clone(),
            self.api_key.clone(),
            super::AuthStyle::Bearer,
            self.authority_fingerprint.clone(),
            self.timeout_policy,
            self.client.clone(),
            input_types,
        )
    }
    fn project_legacy_request(&self, mut request: ChatRequest) -> Result<ChatRequest> {
        request.messages = crate::history::project_messages_matching(
            self.name(),
            &request.model,
            None,
            &request.messages,
            crate::history::ProjectionProfile::ServiceDefault,
            |state| {
                !super::responses_api_compatible::replay::is_dialect(state)
                    && state.is_compatible_with(self.name(), &request.model)
            },
        )?;
        Ok(request)
    }
    async fn chat_legacy(&self, request: ChatRequest) -> Result<ChatResponse> {
        let request = crate::tools::policy::prepare_request(self.name(), request)?;
        let request = self.project_legacy_request(request)?;
        let mut prepared = prepare_messages_for_provider_async(
            self.name(),
            request.model.as_str(),
            &self.capabilities(),
            request.rendered_messages_with_compiled_prompt().as_slice(),
        )
        .await?;
        crate::tools::policy::prepare_history(self.name(), &mut prepared.messages)?;
        ensure_no_unrendered_attachments(self.name(), &prepared)?;
        let prepared = self
            .materialize_upload_references(request.model.as_str(), prepared)
            .await?;
        let rendered_messages = Self::convert_messages(&prepared)?;
        let api_request = Self::build_chat_request(&request, rendered_messages, false)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
            .json(&api_request);
        let response = crate::http::non_stream_request(
            request_builder,
            self.timeout_policy
                .for_service_mode(request.service_mode.as_ref()),
        )
        .send()
        .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let native_request_id = crate::usage::native_id(
            response
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let api_response: ApiChatResponse = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;
        let mut usage = api_response
            .usage
            .map(|u| u.normalized())
            .unwrap_or_default()
            .with_native_id(api_response.id.as_deref())
            .with_reported_model(api_response.model.as_deref())
            .with_service_tier(api_response.service_tier.as_deref())
            .with_request_id(native_request_id.as_deref());

        usage.api = Some("chat_completions".into());
        usage.route = crate::usage::route(&self.base_url, "/chat/completions");
        let choice = crate::failure::buffered_chat_choices(
            api_response.event_type.as_deref(),
            api_response.object.as_deref(),
            api_response.error,
            api_response.choices,
        )
        .map_err(|error| crate::usage::with_error_usage(error, &usage))?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("no response from OpenAI"))?;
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
            return Err(anyhow!("no response from OpenAI"));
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

    async fn stream_chat_legacy(&self, request: ChatRequest) -> Result<crate::ProviderStream> {
        let request = crate::tools::policy::prepare_request(self.name(), request)?;
        let request = self.project_legacy_request(request)?;
        let mut prepared = prepare_messages_for_provider_async(
            self.name(),
            request.model.as_str(),
            &self.capabilities(),
            request.rendered_messages_with_compiled_prompt().as_slice(),
        )
        .await?;
        crate::tools::policy::prepare_history(self.name(), &mut prepared.messages)?;
        ensure_no_unrendered_attachments(self.name(), &prepared)?;
        let prepared = self
            .materialize_upload_references(request.model.as_str(), prepared)
            .await?;
        let rendered_messages = Self::convert_messages(&prepared)?;
        let api_request = Self::build_chat_request(&request, rendered_messages, true)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
            .json(&api_request);
        let response = crate::http::send_stream_request(
            request_builder,
            self.timeout_policy
                .for_service_mode(request.service_mode.as_ref()),
        )
        .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let native_request_id = crate::usage::native_id(
            response
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let byte_stream = crate::http::bounded_response_stream(
            response,
            crate::types::ProviderResponseLimits::default().max_transport_bytes,
            "provider_stream",
        );

        let diagnostics = crate::ProviderStreamDiagnostics::default();
        if let Some(id) = native_request_id
            .clone()
            .and_then(|id| pioneer_protocol::ProviderRequestId::try_from(id).ok())
        {
            diagnostics.set_request_id(id);
        }
        let route = crate::usage::route(&self.base_url, "/chat/completions");
        let stream = Self::decode_stream_with_request_id(byte_stream, native_request_id)
            .map(move |result| {
                result.map(|mut chunk| {
                    if chunk.usage.is_some() || chunk.is_final {
                        let usage = chunk.usage.get_or_insert_with(Default::default);
                        usage.api = Some("chat_completions".into());
                        usage.route = route.clone();
                    }
                    chunk
                })
            })
            .boxed();
        Ok(crate::ProviderStream {
            stream,
            diagnostics,
            message_delivery: crate::ProviderMessageDelivery::default(),
        })
    }

    fn build_chat_request(
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
    ) -> Result<ApiChatRequest> {
        let catalog = crate::catalog::model_catalog().ok();
        Self::build_chat_request_with_catalog(request, messages, stream, catalog.as_deref())
    }

    fn build_chat_request_with_catalog(
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
        catalog: Option<&crate::catalog::ModelCatalog>,
    ) -> Result<ApiChatRequest> {
        let generation = crate::generation::chat_fields_from_catalog(catalog, "openai", request)?;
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
            reasoning_effort: None,
            stream,
            stream_options: stream.then(|| serde_json::json!({"include_usage": true})),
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

    pub(crate) fn with_timeout_policy_and_authority(
        api_key: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
        authority_fingerprint: impl Into<String>,
    ) -> Self {
        Self::with_base_url_timeout_policy_and_authority(
            api_key,
            BASE_URL,
            timeout_policy,
            authority_fingerprint,
        )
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
        let base_url = base_url.into();
        let mut digest = sha2::Sha256::new();
        digest.update(b"pioneer-provider-authority-v1");
        digest.update([0]);
        digest.update(b"<direct-openai>");
        digest.update([0]);
        digest.update(api_key.as_bytes());
        digest.update([0]);
        digest.update(base_url.as_bytes());
        let authority_fingerprint = hex::encode(digest.finalize());
        Self::with_base_url_timeout_policy_and_authority(
            api_key,
            base_url,
            timeout_policy,
            authority_fingerprint,
        )
    }

    pub(crate) fn with_base_url_timeout_policy_and_authority(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
        authority_fingerprint: impl Into<String>,
    ) -> Self {
        let base_url = base_url.into().trim().trim_end_matches('/').to_owned();
        Self {
            api_key: api_key.into(),
            base_url,
            authority_fingerprint: authority_fingerprint.into(),
            timeout_policy,
            client: crate::http::build_client(timeout_policy),
        }
    }

    async fn upload_file(
        &self,
        attachment: &crate::attachments::PreparedAttachment,
        config: &AttachmentPipelineConfig,
    ) -> Result<String> {
        let bytes = attachment_bytes(attachment)?.to_vec();
        let endpoint = format!("{}/files", self.base_url);
        let operation_authority = runtime::AttachmentOperationAuthority::new(
            self.authority_fingerprint.as_str(),
            "upload_file",
            format!("{}#{}", endpoint, attachment.sha256),
        );
        let idempotency_key = Self::upload_idempotency_key(attachment);
        let file_name = attachment.name.clone();
        let mime_type = attachment.mime_type.clone();
        let client = self.client.clone();
        let auth_header = format!("Bearer {}", self.api_key);
        let timeout_policy = self.timeout_policy;

        runtime::execute_with_retry_async(
            "openai",
            "upload_file",
            &operation_authority,
            &config.runtime,
            move |_| {
                let payload = bytes.clone();
                let endpoint = endpoint.clone();
                let idempotency_key = idempotency_key.clone();
                let file_name = file_name.clone();
                let mime_type = mime_type.clone();
                let client = client.clone();
                let auth_header = auth_header.clone();
                let timeout_policy = timeout_policy;
                async move {
                    let file_part = Part::bytes(payload)
                        .file_name(file_name)
                        .mime_str(mime_type.as_str())
                        .map_err(|_| {
                            AttachmentOperationError::non_retryable(OpenAiFileUploadError::new(
                                ProviderFailureClass::ProviderRejected,
                                None,
                                None,
                            ))
                        })?;
                    let form = Form::new()
                        .text("purpose", "user_data")
                        .part("file", file_part);

                    let request_builder = client
                        .post(endpoint)
                        .header("Authorization", auth_header)
                        .header("Idempotency-Key", idempotency_key)
                        .multipart(form);
                    let response = crate::http::non_stream_request(request_builder, timeout_policy)
                        .send()
                        .await
                        .map_err(|error| match error.downcast::<reqwest::Error>() {
                            Ok(error) => Self::classify_upload_reqwest_error(error),
                            Err(_) => AttachmentOperationError::non_retryable(anyhow!(
                                "request observation commit unconfirmed"
                            )),
                        })?;

                    let status = response.status();
                    if !status.is_success() {
                        let retry_after_ms = response
                            .headers()
                            .get(reqwest::header::RETRY_AFTER)
                            .and_then(|value| value.to_str().ok())
                            .and_then(|value| value.trim().parse::<u64>().ok())
                            .map(|seconds| seconds.saturating_mul(1000));
                        let body = match crate::http::read_response_text_bounded(
                            response,
                            16 * 1024,
                            "provider_error_body",
                        )
                        .await
                        {
                            Ok(body) => body,
                            Err(_) => {
                                return Err(AttachmentOperationError::non_retryable(
                                    OpenAiFileUploadError::http(status, "", retry_after_ms),
                                ));
                            }
                        };
                        let error = OpenAiFileUploadError::http(status, &body, retry_after_ms);
                        if status == reqwest::StatusCode::TOO_MANY_REQUESTS
                            || status.is_server_error()
                        {
                            return Err(AttachmentOperationError::retryable(error));
                        }
                        return Err(AttachmentOperationError::non_retryable(error));
                    }

                    let uploaded: OpenAiFileUploadResponse =
                        crate::http::read_response_json_bounded(
                            response,
                            Default::default(),
                            "provider_response",
                        )
                        .await
                        .map_err(|_| {
                            AttachmentOperationError::non_retryable(
                                OpenAiFileUploadError::response(),
                            )
                        })?;
                    Ok(uploaded.id)
                }
            },
        )
        .await
    }

    async fn file_id_for_upload(
        &self,
        model: &str,
        attachment: &crate::attachments::PreparedAttachment,
        config: &AttachmentPipelineConfig,
    ) -> Result<String> {
        let model_family = model_family_for_model(model);
        if let Some(file_id) = lookup_uploaded_reference_with_artifact_for_authority(
            config,
            "openai",
            model_family.as_str(),
            AttachmentTransportKind::Upload,
            attachment.sha256.as_str(),
            self.authority_fingerprint.as_str(),
            attachment.artifact.as_ref(),
        )
        .await?
        {
            return Ok(file_id);
        }

        let file_id = self.upload_file(attachment, config).await?;
        store_uploaded_reference_for_authority(
            config,
            "openai",
            model_family.as_str(),
            AttachmentTransportKind::Upload,
            attachment,
            file_id.as_str(),
            self.authority_fingerprint.as_str(),
        )
        .await?;
        Ok(file_id)
    }

    async fn materialize_upload_references(
        &self,
        model: &str,
        prepared: PreparedProviderMessages,
    ) -> Result<PreparedProviderMessages> {
        let config = default_attachment_pipeline_config();
        let mut prepared = prepared;
        for attachment in &mut prepared.attachments {
            if attachment.kind != InputContentType::File
                || attachment.transport_plan.kind != AttachmentTransportKind::Upload
            {
                continue;
            }

            if matches!(
                attachment.source,
                PreparedAttachmentSource::Reference { .. }
            ) {
                continue;
            }

            let file_id = self.file_id_for_upload(model, attachment, &config).await?;
            attachment.source = PreparedAttachmentSource::Reference { reference: file_id };
            attachment.bytes = None;
        }
        Ok(prepared)
    }

    fn upload_idempotency_key(attachment: &crate::attachments::PreparedAttachment) -> String {
        format!(
            "openai-upload:{}:{}:{}",
            attachment.sha256, attachment.mime_type, attachment.size_bytes
        )
    }

    fn classify_upload_reqwest_error(error: reqwest::Error) -> AttachmentOperationError {
        let retryable = error.is_timeout()
            || error.is_connect()
            || error.is_request()
            || error.is_body()
            || error.is_decode();
        let safe = OpenAiFileUploadError::transport(&error);
        if retryable {
            return AttachmentOperationError::retryable(safe);
        }
        AttachmentOperationError::non_retryable(safe)
    }

    fn audio_format_from_mime(mime: &str) -> Result<&'static str> {
        match mime {
            "audio/wav" | "audio/x-wav" => Ok("wav"),
            "audio/mpeg" | "audio/mp3" => Ok("mp3"),
            _ => Err(anyhow!(
                "provider `openai` only supports `audio/wav` and `audio/mpeg` for input_audio, got `{mime}`"
            )),
        }
    }

    fn build_file_part(
        attachment: &crate::attachments::PreparedAttachment,
    ) -> Result<ApiContentPart> {
        let file = match &attachment.source {
            PreparedAttachmentSource::Reference { reference } => ApiFilePart {
                file_data: None,
                file_id: Some(reference.clone()),
                filename: None,
            },
            _ => ApiFilePart {
                file_data: Some(BASE64.encode(attachment_bytes(attachment)?)),
                file_id: None,
                filename: Some(attachment.name.clone()),
            },
        };

        Ok(ApiContentPart::File { file })
    }

    fn build_parts(
        text: &str,
        attachments: &[&crate::attachments::PreparedAttachment],
        include_text: bool,
    ) -> Result<Vec<ApiContentPart>> {
        let mut parts = Vec::new();
        if include_text && !text.is_empty() {
            parts.push(ApiContentPart::Text {
                text: text.to_owned(),
            });
        }

        for attachment in attachments {
            match attachment.kind {
                InputContentType::Image => {
                    parts.push(ApiContentPart::ImageUrl {
                        image_url: ApiImageUrl {
                            url: attachment_data_url(attachment)?,
                        },
                    });
                }
                InputContentType::File => {
                    if attachment.transport_plan.kind == AttachmentTransportKind::Upload
                        && !matches!(
                            attachment.source,
                            PreparedAttachmentSource::Reference { .. }
                        )
                    {
                        return Err(anyhow!(
                            "provider `openai` expected file upload to produce file_id for `{}`",
                            attachment.name
                        ));
                    }
                    parts.push(Self::build_file_part(attachment)?);
                }
                InputContentType::Audio => {
                    let format = Self::audio_format_from_mime(attachment.mime_type.as_str())?;
                    parts.push(ApiContentPart::InputAudio {
                        input_audio: ApiInputAudioPart {
                            data: BASE64.encode(attachment_bytes(attachment)?),
                            format: format.to_owned(),
                        },
                    });
                }
                _ => {
                    return Err(anyhow!(
                        "provider `openai` does not support {:?} attachments in chat/completions yet",
                        attachment.kind
                    ));
                }
            }
        }

        Ok(parts)
    }

    fn convert_messages(prepared: &PreparedProviderMessages) -> Result<Vec<ApiMessage>> {
        let mut rendered = Vec::new();
        for (message_index, message) in prepared.messages.iter().enumerate() {
            let attachments = prepared
                .attachments_for_message(message_index)
                .collect::<Vec<_>>();
            let tool_calls = message.tool_calls.as_ref().map(|tool_calls| {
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
                    .collect::<Vec<_>>()
            });

            if attachments.is_empty() {
                let content = if message.content.is_empty() && tool_calls.is_some() {
                    None
                } else {
                    Some(ApiMessageContent::Text(message.content.clone()))
                };
                rendered.push(ApiMessage {
                    role: match message.role {
                        Role::System => "system".into(),
                        Role::User => "user".into(),
                        Role::Assistant => "assistant".into(),
                        Role::Tool => "tool".into(),
                    },
                    content,
                    reasoning_content: Self::replay_reasoning_content(message),
                    tool_calls,
                    tool_call_id: message.tool_call_id.clone(),
                    name: message.name.clone(),
                });
                continue;
            }

            if message.role == Role::Tool {
                let tool_content = if message.content.is_empty() {
                    "{}".to_owned()
                } else {
                    message.content.clone()
                };
                rendered.push(ApiMessage {
                    role: "tool".to_owned(),
                    content: Some(ApiMessageContent::Text(tool_content)),
                    reasoning_content: Self::replay_reasoning_content(message),
                    tool_calls,
                    tool_call_id: message.tool_call_id.clone(),
                    name: message.name.clone(),
                });

                let mut parts = vec![ApiContentPart::Text {
                    text: "Analyze the attached tool media context and continue.".to_owned(),
                }];
                parts.extend(Self::build_parts(
                    message.content.as_str(),
                    &attachments,
                    false,
                )?);
                rendered.push(ApiMessage {
                    role: "user".to_owned(),
                    content: Some(ApiMessageContent::Parts(parts)),
                    reasoning_content: None,
                    tool_calls: None,
                    tool_call_id: None,
                    name: None,
                });
                continue;
            }

            let parts = Self::build_parts(message.content.as_str(), &attachments, true)?;
            rendered.push(ApiMessage {
                role: match message.role {
                    Role::System => "system".into(),
                    Role::User => "user".into(),
                    Role::Assistant => "assistant".into(),
                    Role::Tool => "tool".into(),
                },
                content: Some(ApiMessageContent::Parts(parts)),
                reasoning_content: Self::replay_reasoning_content(message),
                tool_calls,
                tool_call_id: message.tool_call_id.clone(),
                name: message.name.clone(),
            });
        }

        Ok(rendered)
    }

    fn replay_reasoning_content(message: &crate::types::ChatMessage) -> Option<String> {
        (message.role == Role::Assistant)
            .then(|| message.reasoning_content.clone())
            .flatten()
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

    fn embeddings_url(&self) -> String {
        format!("{}/embeddings", self.base_url)
    }

    async fn api_error(response: reqwest::Response) -> anyhow::Error {
        crate::http::provider_api_error(response, "OpenAI").await
    }
}

// The same decoder is used by HTTP transport and in-memory regression fixtures.
impl OpenAiProvider {
    #[cfg(test)]
    pub(super) fn decode_stream(
        byte_stream: BoxStream<'static, Result<bytes::Bytes>>,
    ) -> BoxStream<'static, Result<StreamChunk>> {
        Self::decode_stream_with_request_id(byte_stream, None)
    }

    fn decode_stream_with_request_id(
        byte_stream: BoxStream<'static, Result<bytes::Bytes>>,
        native_request_id: Option<String>,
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
                                    .with_reported_model(resp.model.as_deref())
                                    .with_service_tier(resp.service_tier.as_deref());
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
                                if let Some(rc) =
                                    choice.delta.reasoning_content.or(choice.delta.reasoning)
                                {
                                    if !rc.is_empty() {
                                        if tx.send(Ok(StreamChunk::reasoning(rc))).await.is_err() {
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
                                        ProviderTermination::from_openai_reason(reason.as_str());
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
                                    // Usage may arrive in a later empty-choices frame.
                                    terminal_reason = Some(termination);
                                }
                            }
                        }
                        Err(_) => {
                            if tx
                                .send(Err(
                                    ResponseProtocolError("malformed OpenAI SSE frame").into()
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
impl crate::traits::Provider for OpenAiProvider {
    fn image_usage_profile(&self, image_count: usize) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "image_generation".into(),
            api_version: None,
            route: crate::usage::route(
                &self.base_url,
                if image_count > 0 {
                    "/images/edits"
                } else {
                    "/images/generations"
                },
            ),
        }
    }

    fn embedding_usage_profile(&self) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "embeddings".into(),
            api_version: None,
            route: crate::usage::route(&self.base_url, "/embeddings"),
        }
    }

    fn keeps_tools_when_disabled(&self, _model: &str) -> bool {
        self.base_url == BASE_URL
    }

    fn usage_api(&self) -> &'static str {
        "responses"
    }
    fn usage_route(&self) -> Option<String> {
        crate::usage::route(&self.base_url, "/responses")
    }

    fn name(&self) -> &str {
        "openai"
    }

    fn authority_fingerprint(&self) -> Option<&str> {
        Some(self.authority_fingerprint.as_str())
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            streaming: true,
            vision: true,
            tool_calling: true,
            decision: true,
            embeddings: true,
            transcription: false,
            input_types: ProviderInputCapabilities {
                text: true,
                file: InputTypeSupport {
                    native: true,
                    file_upload: true,
                    data_url_inline: false,
                    text_fallback: false,
                },
                image: InputTypeSupport::data_url_inline_only(),
                audio: InputTypeSupport::native_inline_only(),
                video: InputTypeSupport::disabled(),
            },
        }
    }

    fn classify_failure(&self, error: &anyhow::Error) -> Option<ProviderFailureClassification> {
        error
            .downcast_ref::<OpenAiFileUploadError>()
            .map(|upload| upload.classification.clone())
            .or_else(|| {
                error
                    .downcast_ref::<OpenAiEmbeddingHttpFailure>()
                    .map(|failure| failure.0.clone())
            })
            .or_else(|| super::responses_api_compatible::classify_failure(error))
            .or_else(|| crate::failure::classify_stream_error(error))
            .or_else(|| crate::failure::classify_http_error(error))
    }

    async fn prepare_input_budget(
        &self,
        request: ChatRequest,
    ) -> Result<crate::attachments::PreparedInputBudget> {
        if chat_only_audio_model(&request.model) {
            let request = crate::tools::policy::prepare_request(self.name(), request)?;
            crate::generation::chat_fields(self.name(), &request)?;
            let request = self.project_legacy_request(request)?;
            crate::attachments::input_estimate::prepare(self.name(), &self.capabilities(), request)
                .await
        } else {
            self.responses_adapter().prepare_input_budget(request).await
        }
    }
    fn request_usage_profile(&self, request: &ChatRequest) -> Result<crate::ProviderUsageProfile> {
        let audio = chat_only_audio_model(&request.model);
        Ok(crate::ProviderUsageProfile {
            api: if audio {
                "chat_completions"
            } else {
                "responses"
            }
            .into(),
            api_version: None,
            route: crate::usage::route(
                &self.base_url,
                if audio {
                    "/chat/completions"
                } else {
                    "/responses"
                },
            ),
        })
    }
    fn supports_non_stream_recovery(&self) -> bool {
        true
    }

    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse> {
        if chat_only_audio_model(&request.model) {
            return self.chat_legacy(request).await;
        }
        let adapter = self.responses_adapter();
        let mut prepared = adapter.prepare(request, &adapter.capabilities()).await?;
        prepared.messages = self
            .materialize_upload_references(&prepared.request.model, prepared.messages)
            .await?;
        adapter.execute_chat(prepared).await
    }
    async fn stream_chat(
        &self,
        request: ChatRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk>>> {
        Ok(self.stream_chat_with_diagnostics(request).await?.stream)
    }
    async fn stream_chat_with_diagnostics(
        &self,
        request: ChatRequest,
    ) -> Result<crate::ProviderStream> {
        if chat_only_audio_model(&request.model) {
            return self.stream_chat_legacy(request).await;
        }
        let adapter = self.responses_adapter();
        let mut prepared = adapter.prepare(request, &adapter.capabilities()).await?;
        prepared.messages = self
            .materialize_upload_references(&prepared.request.model, prepared.messages)
            .await?;
        adapter.execute_stream(prepared).await
    }

    fn supports_speech_generation(&self) -> bool {
        true
    }

    fn speech_usage_profile(&self) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "speech_generation".into(),
            api_version: None,
            route: crate::usage::route(&self.base_url, "/audio/speech"),
        }
    }
    async fn list_speech_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request = self
            .client
            .get(self.models_url())
            .bearer_auth(&self.api_key);
        crate::speech_generation::list(request, self.timeout_policy, self.name()).await
    }
    async fn generate_speech(
        &self,
        speech: crate::SpeechGenerationRequest,
    ) -> Result<crate::SpeechGenerationResponse> {
        let request = self
            .client
            .post(format!(
                "{}/audio/speech",
                self.base_url.trim_end_matches('/')
            ))
            .bearer_auth(&self.api_key);
        crate::speech_generation::generate(request, self.timeout_policy, self.name(), speech).await
    }

    fn video_usage_profile(&self, _image_count: usize) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "video_generation".into(),
            api_version: None,
            route: crate::usage::route(&self.base_url, "/videos"),
        }
    }

    fn supports_video_generation(&self) -> bool {
        true
    }

    async fn list_video_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request = self
            .client
            .get(self.models_url())
            .bearer_auth(&self.api_key);
        let mut models =
            crate::video_generation::list(request, self.timeout_policy, self.name(), false).await?;
        crate::media::limit_references(&mut models, 1);
        Ok(models)
    }

    async fn generate_video(
        &self,
        request: crate::VideoGenerationRequest,
    ) -> Result<crate::video_generation::Job> {
        let base = self.base_url.trim_end_matches('/');
        let form = request.openai_form(None)?;
        let submit = self
            .client
            .post(format!("{base}/videos"))
            .bearer_auth(&self.api_key)
            .multipart(form);
        let data = crate::video_generation::json_response(submit, self.timeout_policy, self.name())
            .await?;
        crate::video_generation::video_job(
            data,
            None,
            |id| {
                self.client
                    .get(format!("{base}/videos/{id}/content"))
                    .bearer_auth(&self.api_key)
            },
            self.timeout_policy,
            self.name(),
        )
        .await
    }

    async fn poll_video_generation(
        &self,
        job: &crate::ProviderOperationHandle,
    ) -> Result<crate::video_generation::Job> {
        let base = self.base_url.trim_end_matches('/');
        let id = crate::video_generation::segment(job.id())?;
        let poll = self
            .client
            .get(format!("{base}/videos/{id}"))
            .bearer_auth(&self.api_key);
        let data =
            crate::video_generation::json_response(poll, self.timeout_policy, self.name()).await?;
        crate::video_generation::video_job(
            data,
            Some(id),
            |id| {
                self.client
                    .get(format!("{base}/videos/{id}/content"))
                    .bearer_auth(&self.api_key)
            },
            self.timeout_policy,
            self.name(),
        )
        .await
    }

    async fn list_image_models(&self) -> Result<Vec<ProviderModelInfo>> {
        crate::image_generation::list(
            self.client
                .get(self.models_url())
                .bearer_auth(&self.api_key),
            self.timeout_policy,
            self.name(),
            false,
        )
        .await
    }

    fn supports_image_generation(&self) -> bool {
        true
    }

    async fn generate_image(
        &self,
        request: crate::ImageGenerationRequest,
    ) -> Result<crate::GenerationResult<crate::ImageGenerationResponse>> {
        let (operation, body) = request.openai_payload(&request.model.id);
        let request = self
            .client
            .post(format!("{}/images/{operation}", self.base_url))
            .bearer_auth(&self.api_key)
            .json(&body);
        crate::image_generation::send(request, self.timeout_policy, self.name()).await
    }

    fn decision_inventory(&self) -> Option<crate::decision::Inventory> {
        Some(crate::decision::Inventory {
            wire: crate::decision::Wire::OpenAi,
            independent: false,
        })
    }

    fn decision_endpoint(
        &self,
        _protocol: Option<crate::decision::Wire>,
    ) -> Result<crate::decision::Endpoint> {
        Ok(crate::decision::Endpoint::new(
            &self.base_url,
            "/decisions",
            crate::decision::Wire::OpenAi,
            self.timeout_policy,
            |url| self.client.post(url).bearer_auth(&self.api_key),
        ))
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
            .map(provider_model_from_openai_model_entry)
            .collect())
    }

    async fn warmup(&self) -> Result<crate::ProviderWarmupOutcome> {
        self.list_models().await?;
        Ok(crate::ProviderWarmupOutcome::Completed)
    }

    async fn list_embedding_models(&self) -> Result<Vec<ProviderModelInfo>> {
        Ok(OPENAI_EMBEDDING_MODELS
            .iter()
            .map(openai_embedding_model_info)
            .collect())
    }

    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse> {
        validate_input(&request.model, &request.input)?;
        super::embedding::EmbeddingBatchLimits::for_model(
            "openai",
            &request.model,
            None,
            None,
            None,
        )?
        .validate_request(&request.input)?;
        let expected_count = request.input.len();
        let api_request = ApiEmbeddingRequest {
            model: request.model,
            input: request.input,
            encoding_format: "float",
        };

        let request_builder = self
            .client
            .post(self.embeddings_url())
            .header("Authorization", format!("Bearer {}", self.api_key))
            .json(&api_request);
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            let retry_after_ms = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .map(|seconds| seconds.saturating_mul(1000));
            let status = response.status().as_u16();
            let mut failure = OpenAiEmbeddingHttpFailure::new(status, retry_after_ms);
            let request_id = crate::usage::native_id(
                response
                    .headers()
                    .get("x-request-id")
                    .and_then(|v| v.to_str().ok()),
            );
            let body =
                crate::http::read_response_text_bounded(response, 16 * 1024, "provider_error_body")
                    .await
                    .ok();
            if status == 400 {
                if let Some(body) = &body {
                    failure.0.class = super::embedding::classify_input_failure(status, body);
                }
            }
            let usage = body
                .as_deref()
                .and_then(|body| {
                    crate::usage::http_error_usage(body, "embeddings", request_id.as_deref())
                })
                .or_else(|| {
                    request_id.map(|request_id| crate::TokenUsage {
                        request_id: Some(request_id),
                        ..Default::default()
                    })
                });
            let error = failure.into();
            return Err(if let Some(usage) = usage {
                crate::usage::with_error_usage(error, &usage)
            } else {
                error
            });
        }

        let request_id = crate::usage::native_id(
            response
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let response = crate::http::read_response_json_bounded::<ApiEmbeddingResponse>(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;
        super::embedding::with_request_id(response.into_response(expected_count), request_id)
    }
}

fn provider_model_from_openai_model_entry(m: ApiModelEntry) -> ProviderModelInfo {
    let capabilities = ProviderModelCapabilities {
        decision: m.metadata.decision_support(),
        ..Default::default()
    };

    ProviderModelInfo {
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        id: m.id.clone(),
        name: None,
        description: None,
        created: m.created,
        provider: "openai".to_owned(),
        owned_by: m.owned_by,
        limits: ProviderModelLimits::default(),
        capabilities,
        transcription: None,
        pricing: None,
        active: Some(true),
        family: None,
        lifecycle_status: None,
    }
}

fn openai_embedding_model_info(model: &OpenAiEmbeddingModelDefinition) -> ProviderModelInfo {
    ProviderModelInfo {
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        id: model.id.to_owned(),
        name: Some(model.name.to_owned()),
        description: Some(model.description.to_owned()),
        created: None,
        provider: "openai".to_owned(),
        owned_by: Some("openai".to_owned()),
        limits: ProviderModelLimits::default(),
        capabilities: ProviderModelCapabilities {
            embeddings: Some(true),
            ..ProviderModelCapabilities::default()
        },
        transcription: None,
        pricing: None,
        active: Some(true),
        family: Some("embedding".to_owned()),
        lifecycle_status: None,
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn service_tiers_reach_chat_body_but_pro_and_ultrafast_do_not() {
        use pioneer_protocol::{NativeServiceModePlan, OpenAiTier, ServiceModeParameters as P};
        let catalog = crate::generation::test_catalog_model(
            "openai",
            "chat-fixture",
            "gpt-5.4",
            serde_json::json!({"api":"openai-completions"}),
        );
        let mut req = crate::generation::test_request("chat-fixture");
        for (parameters, wire) in [
            (P::OpenAiStandard, "default"),
            (
                P::OpenAiTier {
                    tier: OpenAiTier::Priority,
                },
                "priority",
            ),
            (
                P::OpenAiTier {
                    tier: OpenAiTier::Flex,
                },
                "flex",
            ),
        ] {
            req.service_mode = Some(NativeServiceModePlan {
                id: wire.into(),
                parameters,
            });
            for stream in [false, true] {
                let body = serde_json::to_value(
                    OpenAiProvider::build_chat_request_with_catalog(
                        &req,
                        vec![],
                        stream,
                        Some(&catalog),
                    )
                    .unwrap(),
                )
                .unwrap();
                assert_eq!(body["service_tier"], wire);
                assert_eq!(body["model"], "chat-fixture");
            }
        }
        for parameters in [
            P::OpenAiPro,
            P::OpenAiTier {
                tier: OpenAiTier::Ultrafast,
            },
        ] {
            req.service_mode = Some(NativeServiceModePlan {
                id: "unsupported".into(),
                parameters,
            });
            assert!(
                OpenAiProvider::build_chat_request_with_catalog(
                    &req,
                    vec![],
                    false,
                    Some(&catalog)
                )
                .is_err()
            );
        }
    }

    #[test]
    fn native_openai_honors_negative_fresh_source_temperature() {
        let catalog = crate::generation::test_source_temperature("openai", "gpt-4.1-nano");
        for reasoning in [
            None,
            Some(ReasoningConfig::Disabled),
            Some(ReasoningConfig::Effort(ReasoningEffort::High)),
        ] {
            let mut request = crate::generation::test_request("gpt-4.1-nano");
            request.reasoning = reasoning;
            request.temperature = Some(0.7);
            for stream in [false, true] {
                assert!(
                    OpenAiProvider::build_chat_request_with_catalog(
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

    #[test]
    fn catalog_controls_arbitrary_chat_model_and_unknown_effort_is_rejected() {
        let id = "quartz-custom-782";
        let catalog = crate::generation::test_catalog_model(
            "openai",
            id,
            "gpt-5.4",
            serde_json::json!({"api":"openai-completions", "reasoning":true,
                "compat":{"supportsReasoningEffort":true,"maxTokensField":"max_completion_tokens"},
                "thinkingLevelMap":{"high":"high","off":"none"}}),
        );
        for stream in [false, true] {
            let mut request = crate::generation::test_request(id);
            let body = serde_json::to_value(
                OpenAiProvider::build_chat_request_with_catalog(&request, vec![], stream, None)
                    .unwrap(),
            )
            .unwrap();
            assert!(body.get("reasoning_effort").is_none());
            for (selection, expected) in [
                (ReasoningConfig::Effort(ReasoningEffort::High), "high"),
                (ReasoningConfig::Disabled, "none"),
            ] {
                request.reasoning = Some(selection);
                assert!(
                    OpenAiProvider::build_chat_request_with_catalog(&request, vec![], stream, None)
                        .is_err()
                );
                let body = serde_json::to_value(
                    OpenAiProvider::build_chat_request_with_catalog(
                        &request,
                        vec![],
                        stream,
                        Some(&catalog),
                    )
                    .unwrap(),
                )
                .unwrap();
                assert_eq!(body["model"], id);
                assert_eq!(body["reasoning_effort"], expected);
                assert_eq!(body["max_completion_tokens"], 1024);
                assert_eq!(body["stream"], stream);
                assert!(body.get("max_tokens").is_none());
            }
            request.reasoning = Some(ReasoningConfig::Effort(ReasoningEffort::Low));
            assert!(
                OpenAiProvider::build_chat_request_with_catalog(
                    &request,
                    vec![],
                    stream,
                    Some(&catalog)
                )
                .is_err()
            );
        }
    }
    use super::*;

    #[test]
    fn embedding_http_failure_survives_provider_classifier_without_error_body() {
        use crate::Provider;
        let provider = OpenAiProvider::new("unused-fixture-key");
        for (status, class) in [
            (403, ProviderFailureClass::AuthOrPermission),
            (429, ProviderFailureClass::RateLimit),
            (503, ProviderFailureClass::Provider5xx),
            (408, ProviderFailureClass::NetworkTransient),
        ] {
            let error = anyhow::Error::new(OpenAiEmbeddingHttpFailure::new(status, Some(2000)))
                .context("embedding request");
            let failure = provider
                .classify_failure(&error)
                .expect("typed embedding status");
            assert_eq!(failure.class, class);
            assert_eq!(failure.http_status, Some(status));
            assert_eq!(failure.retry_after_ms, Some(2000));
            assert!(!format!("{error:?}").contains("unused-fixture-key"));
        }
    }

    #[tokio::test]
    async fn g09_direct_embedding_adapter_rejects_invalid_batch_before_network() {
        let provider = OpenAiProvider::new("unused-fixture-key");
        for model in [
            "text-embedding-3-small",
            "text-embedding-3-large",
            "text-embedding-ada-002",
        ] {
            let error = provider
                .embed(EmbeddingRequest::new(model, vec!["short".to_owned(); 2048]))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("budget"));
            let error = provider
                .embed(EmbeddingRequest::new(model, vec!["abcd".repeat(8193)]))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("token budget"));
        }
    }

    #[test]
    fn embedding_wire_contract_has_actual_endpoint_model_input_encoding_and_usage() {
        let provider = OpenAiProvider::new("fixture-key");
        assert_eq!(
            provider.embeddings_url(),
            "https://api.openai.com/v1/embeddings"
        );
        let input = vec!["first".to_owned(), "second".to_owned()];
        let body = ApiEmbeddingRequest {
            model: "text-embedding-3-small".to_owned(),
            input: input.clone(),
            encoding_format: "float",
        };
        assert_eq!(
            serde_json::to_value(body).unwrap(),
            serde_json::json!({
                "model": "text-embedding-3-small", "input": input, "encoding_format": "float"
            })
        );
        let response: ApiEmbeddingResponse = serde_json::from_value(serde_json::json!({
            "data": [{"index":1,"embedding":[2.0]},{"index":0,"embedding":[1.0]}],
            "usage": {"prompt_tokens":7,"total_tokens":7}
        }))
        .unwrap();
        assert_eq!(
            ordered_vectors(response.data, 2).unwrap(),
            vec![vec![1.0], vec![2.0]]
        );
        let usage: crate::types::TokenUsage = response.usage.unwrap().into();
        assert_eq!(usage.input_tokens, Some(7));
        assert_eq!(usage.output_tokens, Some(0));
        for bad in [serde_json::json!(-1), serde_json::json!(0.5)] {
            assert!(
                serde_json::from_value::<ApiEmbeddingResponse>(serde_json::json!({
                    "data":[{"index":bad,"embedding":[1.0]}]
                }))
                .is_err()
            );
        }
    }
    use crate::attachments::{prepare_messages_for_provider, prepare_messages_for_provider_model};
    use crate::traits::Provider;
    use crate::types::{
        AttachmentDataSource, ChatMessage, MessageAttachment, MessageContentPart,
        ProviderReplayState, ProviderToolCall, ReasoningConfig, ReasoningEffort,
    };

    #[test]
    fn active_foreign_replay_is_rejected_before_openai_serializer_can_ignore_it() {
        let provider = OpenAiProvider::new("test-key");
        let mut message = ChatMessage::assistant("partial");
        message.provider_replay_state = Some(ProviderReplayState::for_model(
            "openrouter",
            "source-model",
            serde_json::json!({"opaque":"state"}),
        ));
        let error = prepare_messages_for_provider_model(
            provider.name(),
            "gpt-target",
            &provider.capabilities(),
            &[message],
        )
        .expect_err("foreign active replay must fail before OpenAI wire conversion");
        assert!(
            error
                .downcast_ref::<crate::history::IncompatibleProviderReplayContinuation>()
                .is_some()
        );
    }

    #[test]
    fn creates_with_api_key() {
        let provider = OpenAiProvider::new("sk-test-key");
        assert_eq!(provider.api_key, "sk-test-key");
        assert_eq!(provider.base_url, BASE_URL);
    }

    #[test]
    fn chat_completions_url_with_custom_base() {
        let provider = OpenAiProvider::with_base_url("key", "http://localhost:3000");
        assert_eq!(
            provider.chat_completions_url(),
            "http://localhost:3000/chat/completions"
        );
    }

    #[test]
    fn model_names_without_native_facts_leave_reasoning_unknown() {
        for id in ["gpt-5.5", "custom-model"] {
            let model = provider_model_from_openai_model_entry(
                serde_json::from_value(serde_json::json!({"id":id,"created":1})).unwrap(),
            );
            assert!(model.capabilities.reasoning.is_none());
            assert!(model.capabilities.thinking.is_none());
            assert_eq!(model.created, Some(1));
        }
    }

    #[test]
    fn openai_embedding_model_list_exposes_only_embedding_models() {
        let models = OPENAI_EMBEDDING_MODELS
            .iter()
            .map(openai_embedding_model_info)
            .collect::<Vec<_>>();

        assert_eq!(
            models
                .iter()
                .map(|model| model.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "text-embedding-3-small",
                "text-embedding-3-large",
                "text-embedding-ada-002"
            ]
        );
        assert_eq!(models[0].name.as_deref(), Some("Text Embedding 3 Small"));
        assert_eq!(
            models[1].description.as_deref(),
            Some("3072-dimensional embedding model optimized for higher retrieval quality.")
        );
        assert!(
            models
                .iter()
                .all(|model| model.capabilities.embeddings == Some(true))
        );
    }

    #[test]
    fn convert_messages_maps_roles() {
        let messages = vec![
            ChatMessage::system("Be helpful"),
            ChatMessage::user("Hello"),
            ChatMessage::assistant("Hi!"),
        ];

        let provider = OpenAiProvider::new("test-key");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = OpenAiProvider::convert_messages(&prepared).unwrap();

        assert_eq!(api_messages.len(), 3);
        assert_eq!(api_messages[0].role, "system");
        assert!(matches!(
            api_messages[0].content,
            Some(ApiMessageContent::Text(ref text)) if text == "Be helpful"
        ));
        assert_eq!(api_messages[1].role, "user");
        assert_eq!(api_messages[2].role, "assistant");
    }

    #[test]
    fn convert_messages_replays_assistant_reasoning_content() {
        let messages = vec![ChatMessage::assistant_tool_calls_with_reasoning(
            None::<String>,
            Some("provider reasoning token"),
            vec![ProviderToolCall {
                id: "call_1".to_owned(),
                name: "read_skill".to_owned(),
                arguments: "{\"slug\":\"weather\"}".to_owned(),
            }],
        )];

        let provider = OpenAiProvider::new("test-key");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = OpenAiProvider::convert_messages(&prepared).unwrap();

        assert_eq!(
            api_messages[0].reasoning_content.as_deref(),
            Some("provider reasoning token")
        );
        assert!(api_messages[0].content.is_none());
    }

    #[test]
    fn convert_messages_tool_attachment_splits_into_tool_and_user_messages() {
        let mut tool_message =
            ChatMessage::tool_result("call_1", "cua_get_window_state", "{\"status\":\"ok\"}");
        tool_message.content_parts.push(MessageContentPart::image(MessageAttachment {
            mime_type: "image/png".to_owned(),
            name: Some("snapshot.png".to_owned()),
            size_bytes: None,
            sha256: None,
            source: AttachmentDataSource::Bytes {
                base64_data:
                    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+VrWQAAAAASUVORK5CYII="
                        .to_owned(),
            },
            artifact: None,
        }));

        let messages = vec![ChatMessage::user("hello"), tool_message];
        let provider = OpenAiProvider::new("test-key");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = OpenAiProvider::convert_messages(&prepared).unwrap();

        assert_eq!(api_messages.len(), 3);
        assert_eq!(api_messages[0].role, "user");
        assert_eq!(api_messages[1].role, "tool");
        assert_eq!(api_messages[1].tool_call_id.as_deref(), Some("call_1"));
        assert_eq!(
            api_messages[1].name.as_deref(),
            Some("cua_get_window_state")
        );
        assert_eq!(api_messages[2].role, "user");
        match api_messages[2].content.as_ref() {
            Some(ApiMessageContent::Parts(parts)) => {
                assert!(
                    parts
                        .iter()
                        .any(|part| matches!(part, ApiContentPart::ImageUrl { .. }))
                );
            }
            _ => panic!("expected user parts message for tool attachment"),
        }
    }

    #[test]
    fn api_request_serializes_correctly() {
        let request = ApiChatRequest {
            generation: Default::default(),
            model: "gpt-4o".into(),
            messages: vec![
                ApiMessage {
                    role: "system".into(),
                    content: Some(ApiMessageContent::Text("You are helpful".into())),
                    reasoning_content: None,
                    tool_calls: None,
                    tool_call_id: None,
                    name: None,
                },
                ApiMessage {
                    role: "user".into(),
                    content: Some(ApiMessageContent::Text("Hello".into())),
                    reasoning_content: None,
                    tool_calls: None,
                    tool_call_id: None,
                    name: None,
                },
            ],
            temperature: Some(0.7),
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning_effort: None,
            stream: false,
            stream_options: None,
        };

        let json = serde_json::to_string(&request).unwrap();

        assert!(json.contains("gpt-4o"));
        assert!(json.contains("\"role\":\"system\""));
        assert!(json.contains("\"temperature\":0.7"));
        assert!(json.contains("\"stream\":false"));
        assert!(!json.contains("max_tokens"));
    }

    #[test]
    fn stream_response_empty_delta() {
        let json = r#"{"choices":[{"delta":{},"finish_reason":null}]}"#;
        let response: StreamResponse = serde_json::from_str(json).unwrap();
        assert!(
            response.choices.decode().unwrap()[0]
                .delta
                .content
                .is_none()
        );
    }

    #[test]
    fn default_endpoint_and_capabilities() {
        use crate::traits::Provider;
        let provider = OpenAiProvider::new("key");
        assert_eq!(
            provider.chat_completions_url(),
            "https://api.openai.com/v1/chat/completions"
        );
        let caps = provider.capabilities();
        assert!(caps.streaming);
        assert!(caps.vision);
    }

    #[test]
    fn api_response_choices_and_absent_usage_mapping() {
        let cases: [(&str, &[Option<&str>]); 3] = [
            (
                r#"{"choices":[{"message":{"content":"Hi from OpenAI"}}]}"#,
                &[Some("Hi from OpenAI")],
            ),
            (
                r#"{"choices":[{"message":{"content":"Hello"}}]}"#,
                &[Some("Hello")],
            ),
            (r#"{"choices":[]}"#, &[]),
        ];
        for (json, expected_contents) in cases {
            let response: ApiChatResponse = serde_json::from_str(json).unwrap();
            let choices = response.choices.decode().unwrap().unwrap();
            let contents = choices
                .iter()
                .map(|choice| choice.message.content.as_deref())
                .collect::<Vec<_>>();
            assert_eq!(contents.as_slice(), expected_contents, "{json}");
            assert!(response.usage.is_none(), "{json}");
        }
    }
}

#[cfg(test)]
mod media_contract_tests {
    use super::*;
    use crate::{AttachmentDataSource, MessageAttachment, MessageContentPart};
    use crate::{ChatMessage, Provider};
    #[test]
    fn chat_pdf_inline_bytes_and_internal_owned_upload_use_different_fields() {
        let provider = OpenAiProvider::new("unused");
        let pdf_bytes = crate::attachments::regression::pdf(1);
        let file = MessageAttachment {
            mime_type: "application/pdf".into(),
            name: Some("doc.pdf".into()),
            size_bytes: None,
            sha256: None,
            source: AttachmentDataSource::Bytes {
                base64_data: BASE64.encode(&pdf_bytes),
            },
            artifact: None,
        };
        let mut prepared = crate::attachments::prepare_messages_for_provider(
            "openai",
            &provider.capabilities(),
            &[ChatMessage::user_parts(vec![MessageContentPart::file(
                file,
            )])],
        )
        .unwrap();
        let inline = serde_json::to_value(
            OpenAiProvider::build_file_part(&prepared.attachments[0]).unwrap(),
        )
        .unwrap();
        assert_eq!(inline["file"]["file_data"], BASE64.encode(&pdf_bytes));
        assert_eq!(inline["file"]["filename"], "doc.pdf");
        assert!(inline["file"].get("file_id").is_none());
        // Simulate the existing authority-scoped upload's result AFTER bytes
        // were checked. A caller-supplied reference is rejected before this.
        prepared.attachments[0].source = PreparedAttachmentSource::Reference {
            reference: "file-owned-upload".into(),
        };
        prepared.attachments[0].transport_plan.kind = AttachmentTransportKind::Upload;
        prepared.attachments[0].bytes = None;
        let uploaded = serde_json::to_value(
            OpenAiProvider::build_file_part(&prepared.attachments[0]).unwrap(),
        )
        .unwrap();
        assert_eq!(uploaded["file"]["file_id"], "file-owned-upload");
        assert!(uploaded["file"].get("file_data").is_none());
    }
    #[test]
    fn chat_audio_format_is_not_derived_from_an_arbitrary_mime_subtype() {
        assert_eq!(
            OpenAiProvider::audio_format_from_mime("audio/wav").unwrap(),
            "wav"
        );
        assert_eq!(
            OpenAiProvider::audio_format_from_mime("audio/mpeg").unwrap(),
            "mp3"
        );
        assert!(OpenAiProvider::audio_format_from_mime("audio/flac").is_err());
    }
}

#[cfg(test)]
mod confirmed_duration_wire_regressions {
    use super::*;
    use crate::{Provider, attachments::regression as fixture};
    use std::sync::Arc;
    #[tokio::test]
    async fn confirmed_mp3_budget_native_projection_and_replay_keep_bytes() {
        let provider = OpenAiProvider::new("unused");
        for (kind, mime, bytes) in fixture::confirmed_wire_inputs("openai") {
            let state = Arc::new(fixture::state(
                "openai",
                "gpt-audio",
                serde_json::json!({"audio":{"maxDurationMillis":2400}}),
            ));
            let budget = fixture::scoped(
                state.clone(),
                provider.prepare_input_budget(fixture::request(
                    "gpt-audio",
                    vec![fixture::part(kind, mime, &bytes)],
                )),
            )
            .await
            .unwrap();
            for _stream in [false, true] {
                // Both Chat routes use this actual native message projection.
                let replay = fixture::scoped(
                    state.clone(),
                    provider.prepare_input_budget(budget.request.clone()),
                )
                .await
                .unwrap();
                let prepared = fixture::scoped(
                    state.clone(),
                    prepare_messages_for_provider_async(
                        "openai",
                        "gpt-audio",
                        &provider.capabilities(),
                        &replay.request.messages,
                    ),
                )
                .await
                .unwrap();
                assert_eq!(prepared.attachments[0].kind, kind);
                assert_eq!(prepared.attachments[0].mime_type, mime);
                let wire =
                    serde_json::to_value(OpenAiProvider::convert_messages(&prepared).unwrap())
                        .unwrap();
                assert_eq!(wire[0]["content"][1]["input_audio"]["format"], "mp3");
                assert_eq!(
                    wire[0]["content"][1]["input_audio"]["data"],
                    BASE64.encode(&bytes)
                );
            }
        }
    }
}

#[cfg(test)]
mod wire_contract_tests {
    use super::*;
    type WireProvider = OpenAiProvider;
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
        let provider = OpenAiProvider::new("fixture-key");
        let (state, canonical) = html_preview_fixture("openai", "openai-completions");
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
            let wire =
                serde_json::to_value(OpenAiProvider::convert_messages(&prepared).unwrap()).unwrap();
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
        let (unsupported, request) = html_preview_fixture("openai", "unsupported-endpoint");
        assert!(
            scoped(unsupported, provider.prepare_input_budget(request))
                .await
                .is_err()
        );
    }
}
