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
use serde::{Deserialize, Serialize};

use pioneer_protocol::{ProviderModelCapabilities, ProviderModelInfo, ProviderModelLimits};

// v1 Chat is GA; date-version deployment routes remain explicitly selectable.
// https://learn.microsoft.com/en-us/rest/api/aifoundry/azureopenai/chat
pub(crate) const DEFAULT_API_VERSION: &str = "v1";

pub struct AzureOpenAiProvider {
    api_key: String,
    resource_name: String,
    base_url: Option<String>,
    deployment_name: String,
    api_version: String,
    timeout_policy: ProviderTimeoutPolicy,
    client: Client,
}

// ── OpenAI-compatible API request types ─────────────────────────────────────

#[derive(Debug, Serialize)]
struct ApiChatRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_cache_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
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
    data: Vec<AzureModelEntry>,
}

#[derive(Debug, Deserialize)]
struct AzureModelEntry {
    id: String,
    #[serde(flatten)]
    metadata: crate::decision::ModelMetadata,
    #[serde(default)]
    created: Option<i64>,
    #[serde(default)]
    owned_by: Option<String>,
}

// ── Implementation ──────────────────────────────────────────────────────────

impl AzureOpenAiProvider {
    fn build_chat_request(
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
    ) -> Result<ApiChatRequest> {
        Self::build_chat_request_with_catalog(
            request,
            messages,
            stream,
            crate::catalog::model_catalog().ok().as_deref(),
        )
    }

    fn build_chat_request_with_catalog(
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
        catalog: Option<&crate::catalog::ModelCatalog>,
    ) -> Result<ApiChatRequest> {
        let generation =
            crate::generation::chat_fields_from_catalog(catalog, "azure_openai", request)?;
        Ok(ApiChatRequest {
            prompt_cache_key: None,
            model: None,
            generation,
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

    fn build_deployment_chat_request(
        &self,
        request: &ChatRequest,
        messages: Vec<ApiMessage>,
        stream: bool,
    ) -> Result<ApiChatRequest> {
        // Generation rules use the resolved base model; v1 routing uses the deployment.
        let mut body = Self::build_chat_request(request, messages, stream)?;
        body.model = self.deployment_model();
        body.prompt_cache_key = self.cache_routing_key(&request.model);
        Ok(body)
    }

    fn cache_routing_key(&self, model: &str) -> Option<String> {
        // Azure documents this hint without an API-version requirement. A
        // configured deployment alias is routing data, never model evidence.
        let endpoint = self.endpoint_root();
        let url = url::Url::parse(&endpoint).ok()?;
        if url.scheme() != "https"
            || !url.host_str().is_some_and(|host| {
                host.ends_with(".openai.azure.com") || host.ends_with(".services.ai.azure.com")
            })
            || !matches!(url.path(), "" | "/")
        {
            return None;
        }
        let native = crate::generation::native_model("azure_openai", model);
        let catalog = crate::generation::uses_public_catalog("azure_openai")
            .then(|| crate::catalog::model_catalog().ok())
            .flatten();
        for fact in ["supportsPromptCacheKey", "supportsPromptCaching"] {
            let supported = native
                .as_ref()
                .and_then(|entry| entry.metadata.get("compat"))
                .and_then(|compat| compat.get(fact))
                .and_then(serde_json::Value::as_bool)
                .or_else(|| {
                    catalog
                        .as_ref()
                        .and_then(|catalog| catalog.model("azure-openai", model))
                        .and_then(|entry| entry.metadata.get("compat"))
                        .and_then(|compat| compat.get(fact))
                        .and_then(serde_json::Value::as_bool)
                });
            if supported == Some(false) {
                return None;
            }
        }
        let authority = crate::attachments::runtime::current_authority_fingerprint()
            .unwrap_or_else(|_| {
                crate::continuation::replay_authority(
                    "azure-chat-cache-routing",
                    &[&endpoint, &self.api_key],
                )
            });
        let authority = crate::continuation::replay_authority(
            "azure-chat-cache-routing",
            &[
                &authority,
                &endpoint,
                &self.deployment_name,
                &self.api_version,
            ],
        );
        crate::prompt_cache::Comparison::begin(&authority)?.affinity_key()
    }

    pub(crate) fn with_version_override(mut self, version: Option<&str>) -> Self {
        if let Some(version) = version {
            self.api_version = version.to_owned();
        }
        self
    }

    fn validate_connection(&self, requires_deployment: bool) -> Result<()> {
        if self.base_url.is_none()
            && (self.resource_name.is_empty()
                || !self
                    .resource_name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-'))
        {
            anyhow::bail!(
                "Azure OpenAI requires AZURE_OPENAI_RESOURCE or an explicit resource/gateway root base URL"
            );
        }
        if requires_deployment && self.deployment_name.trim().is_empty() {
            anyhow::bail!(
                "Azure OpenAI requires AZURE_OPENAI_DEPLOYMENT (deployment name, not base model ID)"
            );
        }
        if self.api_version == "v1" {
            return Ok(());
        }
        if self
            .base_url
            .as_ref()
            .is_some_and(|base| base.ends_with("/openai/v1"))
        {
            anyhow::bail!(
                "Azure date-version Chat requires a resource/gateway root, not an openai/v1 prefix"
            );
        }
        let version = self
            .api_version
            .strip_suffix("-preview")
            .unwrap_or(&self.api_version);
        let bytes = version.as_bytes();
        if bytes.len() != 10
            || !bytes.iter().enumerate().all(|(i, c)| {
                if i == 4 || i == 7 {
                    *c == b'-'
                } else {
                    c.is_ascii_digit()
                }
            })
        {
            anyhow::bail!(
                "Azure Chat requires v1 or a date API version (YYYY-MM-DD or YYYY-MM-DD-preview); Responses needs a separate transport"
            );
        }
        Ok(())
    }

    pub fn new(
        api_key: impl Into<String>,
        resource_name: impl Into<String>,
        deployment_name: impl Into<String>,
    ) -> Self {
        Self::with_timeout_policy(
            api_key,
            resource_name,
            deployment_name,
            ProviderTimeoutPolicy::default(),
        )
    }

    pub fn with_timeout_policy(
        api_key: impl Into<String>,
        resource_name: impl Into<String>,
        deployment_name: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        Self::with_api_version_and_timeout_policy(
            api_key,
            resource_name,
            deployment_name,
            DEFAULT_API_VERSION,
            timeout_policy,
        )
    }

    pub fn with_base_url_and_timeout_policy(
        api_key: impl Into<String>,
        resource_name: impl Into<String>,
        deployment_name: impl Into<String>,
        base_url: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        let mut provider =
            Self::with_timeout_policy(api_key, resource_name, deployment_name, timeout_policy);
        provider.base_url = Some(base_url.into().trim_end_matches('/').to_owned());
        provider
    }

    pub fn with_api_version(
        api_key: impl Into<String>,
        resource_name: impl Into<String>,
        deployment_name: impl Into<String>,
        api_version: impl Into<String>,
    ) -> Self {
        Self::with_api_version_and_timeout_policy(
            api_key,
            resource_name,
            deployment_name,
            api_version,
            ProviderTimeoutPolicy::default(),
        )
    }

    pub fn with_api_version_and_timeout_policy(
        api_key: impl Into<String>,
        resource_name: impl Into<String>,
        deployment_name: impl Into<String>,
        api_version: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        Self {
            api_key: api_key.into(),
            resource_name: resource_name.into(),
            base_url: None,
            deployment_name: deployment_name.into(),
            api_version: api_version.into(),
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
                            format: Self::audio_format_from_mime(attachment.mime_type.as_str()),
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
                        "provider `azure_openai` does not support {:?} attachments in chat/completions yet",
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
                    reasoning_content: (message.role == Role::Assistant)
                        .then(|| message.reasoning_content.clone())
                        .flatten(),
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
                    reasoning_content: None,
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
                reasoning_content: (message.role == Role::Assistant)
                    .then(|| message.reasoning_content.clone())
                    .flatten(),
                tool_calls,
                tool_call_id: message.tool_call_id.clone(),
                name: message.name.clone(),
            });
        }

        Ok(rendered)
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
        if self.api_version == "v1" {
            return format!("{}/openai/v1/chat/completions", self.endpoint_root());
        }
        format!(
            "{}/openai/deployments/{}/chat/completions?api-version={}",
            self.endpoint_root(),
            crate::definition::encode_path_segment(&self.deployment_name),
            self.api_version
        )
    }

    fn build_prepared_chat_request(
        &self,
        request: ChatRequest,
        stream: bool,
        mut prepared: PreparedProviderMessages,
    ) -> Result<ApiChatRequest> {
        use crate::traits::Provider;
        let request = crate::tools::policy::prepare_request(self.name(), request)?;
        crate::tools::policy::prepare_history(self.name(), &mut prepared.messages)?;
        ensure_no_unrendered_attachments(self.name(), &prepared)?;
        self.build_deployment_chat_request(&request, Self::convert_messages(&prepared)?, stream)
    }

    fn models_url(&self) -> String {
        if self.api_version == "v1" {
            return format!("{}/openai/v1/models", self.endpoint_root());
        }
        format!(
            "{}/openai/models?api-version={}",
            self.endpoint_root(),
            self.api_version
        )
    }

    fn endpoint_root(&self) -> String {
        let root = self
            .base_url
            .clone()
            .unwrap_or_else(|| format!("https://{}.openai.azure.com", self.resource_name));
        if self.api_version == "v1" {
            root.strip_suffix("/openai/v1").unwrap_or(&root).to_owned()
        } else {
            root
        }
    }

    fn deployment_model(&self) -> Option<String> {
        (self.api_version == "v1").then(|| self.deployment_name.clone())
    }

    async fn api_error(response: reqwest::Response) -> anyhow::Error {
        crate::http::provider_api_error(response, "Azure OpenAI").await
    }
}

// The same decoder is used by HTTP transport and in-memory regression fixtures.
impl AzureOpenAiProvider {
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
                                    // Usage may arrive in a later empty-choices frame.
                                    terminal_reason = Some(termination);
                                }
                            }
                        }
                        Err(_) => {
                            if tx
                                .send(Err(ResponseProtocolError(
                                    "malformed Azure OpenAI SSE frame",
                                )
                                .into()))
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
impl crate::traits::Provider for AzureOpenAiProvider {
    fn keeps_tools_when_disabled(&self, _model: &str) -> bool {
        self.base_url.is_none()
    }

    fn usage_api(&self) -> &'static str {
        "azure_deployment_chat_completions"
    }
    fn usage_api_version(&self) -> Option<String> {
        let version = self.api_version.as_str();
        let date = version.strip_suffix("-preview").unwrap_or(version);
        (chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok() && date.len() == 10)
            .then(|| version.to_owned())
    }
    fn usage_route(&self) -> Option<String> {
        crate::usage::route(
            &self.chat_completions_url(),
            "/openai/deployments/{deployment}/chat/completions",
        )
    }

    fn name(&self) -> &str {
        "azure_openai"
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
        self.validate_connection(true)?;
        let prepared = prepare_messages_for_provider_async(
            self.name(),
            request.model.as_str(),
            &self.capabilities(),
            request.rendered_messages_with_compiled_prompt().as_slice(),
        )
        .await?;
        let api_request = self.build_prepared_chat_request(request, false, prepared)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("api-key", &self.api_key)
            .json(&api_request);
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let native_request_id = crate::usage::native_id(
            response
                .headers()
                .get("apim-request-id")
                .and_then(|v| v.to_str().ok()),
        );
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
            .with_reported_model(api_response.model.as_deref())
            .with_service_tier(api_response.service_tier.as_deref())
            .with_request_id(native_request_id.as_deref());

        let choice = crate::failure::buffered_chat_choices(
            api_response.event_type.as_deref(),
            api_response.object.as_deref(),
            api_response.error,
            api_response.choices,
        )
        .map_err(|error| crate::usage::with_error_usage(error, &usage))?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("no response from Azure OpenAI"))?;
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
            return Err(anyhow!("no response from Azure OpenAI"));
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
        self.validate_connection(true)?;
        let prepared = prepare_messages_for_provider_async(
            self.name(),
            request.model.as_str(),
            &self.capabilities(),
            request.rendered_messages_with_compiled_prompt().as_slice(),
        )
        .await?;
        let api_request = self.build_prepared_chat_request(request, true, prepared)?;

        let request_builder = self
            .client
            .post(self.chat_completions_url())
            .header("api-key", &self.api_key)
            .json(&api_request);
        let response =
            crate::http::send_stream_request(request_builder, self.timeout_policy).await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let native_request_id = crate::usage::native_id(
            response
                .headers()
                .get("apim-request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let byte_stream = crate::http::bounded_response_stream(
            response,
            crate::types::ProviderResponseLimits::default().max_transport_bytes,
            "provider_stream",
        );

        Ok(Self::decode_stream_with_request_id(
            byte_stream,
            native_request_id,
        ))
    }

    fn video_usage_profile(&self, _image_count: usize) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "video_generation".into(),
            api_version: None,
            route: crate::usage::route(&self.endpoint_root(), "/openai/v1/videos"),
        }
    }

    fn supports_video_generation(&self) -> bool {
        self.api_version == "v1"
    }

    async fn list_video_models(&self) -> Result<Vec<ProviderModelInfo>> {
        self.validate_connection(false)?;
        if !self.supports_video_generation() {
            return Ok(Vec::new());
        }
        let request = self
            .client
            .get(self.models_url())
            .header("api-key", &self.api_key);
        let mut models =
            crate::video_generation::list(request, self.timeout_policy, self.name(), false).await?;
        crate::media::limit_references(&mut models, 1);
        Ok(models)
    }

    async fn generate_video(
        &self,
        request: crate::VideoGenerationRequest,
    ) -> Result<crate::video_generation::Job> {
        self.validate_connection(false)?;
        anyhow::ensure!(
            self.supports_video_generation(),
            "Video requires Azure OpenAI v1"
        );
        let base = format!("{}/openai/v1", self.endpoint_root());
        let form = request.openai_form(Some(&self.deployment_name))?;
        let submit = self
            .client
            .post(format!("{base}/videos"))
            .header("api-key", &self.api_key)
            .multipart(form);
        let data = crate::video_generation::json_response(submit, self.timeout_policy, self.name())
            .await?;
        crate::video_generation::video_job(
            data,
            None,
            |id| {
                self.client
                    .get(format!("{base}/videos/{id}/content"))
                    .header("api-key", &self.api_key)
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
        self.validate_connection(false)?;
        anyhow::ensure!(
            self.supports_video_generation(),
            "Video requires Azure OpenAI v1"
        );
        let base = format!("{}/openai/v1", self.endpoint_root());
        let id = crate::video_generation::segment(job.id())?;
        let poll = self
            .client
            .get(format!("{base}/videos/{id}"))
            .header("api-key", &self.api_key);
        let data =
            crate::video_generation::json_response(poll, self.timeout_policy, self.name()).await?;
        crate::video_generation::video_job(
            data,
            Some(id),
            |id| {
                self.client
                    .get(format!("{base}/videos/{id}/content"))
                    .header("api-key", &self.api_key)
            },
            self.timeout_policy,
            self.name(),
        )
        .await
    }

    async fn list_image_models(&self) -> Result<Vec<ProviderModelInfo>> {
        self.validate_connection(false)?;
        let request = self
            .client
            .get(self.models_url())
            .header("api-key", &self.api_key);
        crate::image_generation::list(request, self.timeout_policy, self.name(), false).await
    }

    fn supports_image_generation(&self) -> bool {
        true
    }

    async fn generate_image(
        &self,
        request: crate::ImageGenerationRequest,
    ) -> Result<crate::GenerationResult<crate::ImageGenerationResponse>> {
        self.validate_connection(false)?;
        // Azure routes requests by deployment, which may be an alias.
        // The base model from discovery supplies capability evidence only.
        let deployment = if self.deployment_name.trim().is_empty() {
            request.model.id.as_str()
        } else {
            self.deployment_name.as_str()
        };
        let (operation, body) = request.openai_payload(deployment);
        let url = if self.api_version == "v1" {
            format!(
                "{}/openai/v1/images/{operation}?api-version=preview",
                self.endpoint_root()
            )
        } else {
            format!(
                "{}/openai/deployments/{}/images/{operation}?api-version={}",
                self.endpoint_root(),
                crate::definition::encode_path_segment(deployment),
                self.api_version
            )
        };
        let request = self
            .client
            .post(url)
            .header("api-key", &self.api_key)
            .json(&body);
        crate::image_generation::send(request, self.timeout_policy, self.name()).await
    }

    fn decision_inventory(&self) -> Option<crate::decision::Inventory> {
        self.validate_connection(true).ok()?;
        Some(crate::decision::Inventory {
            wire: crate::decision::Wire::OpenAi,
            independent: false,
        })
    }

    fn decision_endpoint(
        &self,
        _protocol: Option<crate::decision::Wire>,
    ) -> Result<crate::decision::Endpoint> {
        self.validate_connection(true)?;
        let base = format!("{}/openai/v1", self.endpoint_root());
        Ok(crate::decision::Endpoint::new(
            &base,
            "/decisions",
            crate::decision::Wire::OpenAi,
            self.timeout_policy,
            |url| self.client.post(url).header("api-key", &self.api_key),
        )
        .with_deployment(&self.deployment_name))
    }

    async fn list_models(&self) -> Result<Vec<ProviderModelInfo>> {
        self.validate_connection(false)?;
        let request_builder = self
            .client
            .get(self.models_url())
            .header("api-key", &self.api_key);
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
            .map(|m| {
                let capabilities = ProviderModelCapabilities {
                    decision: m.metadata.decision_support(),
                    ..Default::default()
                };

                ProviderModelInfo {
                    service_modes: None,
                    context_authority: None,
                    context_tiers: Some(pioneer_protocol::ProviderContextTiers::Excluded),
                    id: m.id.clone(),
                    name: None,
                    description: None,
                    created: m.created,
                    provider: "azure_openai".to_owned(),
                    owned_by: m.owned_by,
                    limits: ProviderModelLimits::default(),
                    capabilities,
                    transcription: None,
                    pricing: None,
                    active: Some(true),
                    family: None,
                    lifecycle_status: None,
                }
            })
            .collect())
    }

    async fn warmup(&self) -> Result<crate::ProviderWarmupOutcome> {
        self.validate_connection(true)?;
        self.list_models().await?;
        Ok(crate::ProviderWarmupOutcome::Completed)
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::attachments::prepare_messages_for_provider;
    use crate::traits::Provider;
    use crate::types::{
        AttachmentDataSource, ChatMessage, MessageAttachment, MessageContentPart, ReasoningConfig,
        ReasoningEffort,
    };

    #[test]
    fn actual_azure_identity_preserves_modes_and_parallel_in_both_builders() {
        let provider = AzureOpenAiProvider::new("unused", "unused", "opaque-deployment");
        assert_eq!(provider.name(), "azure_openai");
        for stream in [false, true] {
            for parallel in [None, Some(true), Some(false)] {
                for (choice, expected) in [
                    (ToolChoice::Auto, "auto"),
                    (ToolChoice::None, "none"),
                    (ToolChoice::Required, "required"),
                    (
                        ToolChoice::Tool {
                            name: "lookup".into(),
                        },
                        "named",
                    ),
                ] {
                    let mut request = crate::tools::policy::test_request();
                    // Generation uses the base model; routing keeps the opaque deployment.
                    request.model = "gpt-4o".into();
                    request.max_tokens = Some(128);
                    request.tool_choice = Some(choice.clone());
                    request.parallel_tool_calls = parallel;
                    let prepared = prepare_messages_for_provider(
                        provider.name(),
                        &provider.capabilities(),
                        &request.messages,
                    )
                    .unwrap();
                    let wire = serde_json::to_value(
                        provider
                            .build_prepared_chat_request(request.clone(), stream, prepared)
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(wire["stream"], stream);
                    assert_eq!(wire["max_tokens"], 128);
                    assert!(wire.get("reasoning_effort").is_none());
                    assert_eq!(
                        wire.get("model").and_then(serde_json::Value::as_str),
                        provider.deployment_model().as_deref()
                    );
                    assert_eq!(
                        wire.get("parallel_tool_calls")
                            .and_then(serde_json::Value::as_bool),
                        if matches!(choice, ToolChoice::None) {
                            parallel.filter(|enabled| *enabled)
                        } else {
                            parallel
                        }
                    );
                    if expected == "named" {
                        assert_eq!(wire["tool_choice"]["function"]["name"], "lookup");
                    } else {
                        assert_eq!(wire["tool_choice"], expected);
                    }
                    let canonical =
                        crate::tools::policy::prepare_request("azure-openai", request.clone())
                            .unwrap();
                    let actual =
                        crate::tools::policy::prepare_request(provider.name(), request).unwrap();
                    assert_eq!(actual.parallel_tool_calls, canonical.parallel_tool_calls);
                }
            }
        }
    }

    #[tokio::test]
    async fn actual_azure_entrypoints_reject_responses_only_tools_before_http() {
        let provider = AzureOpenAiProvider::new("unused", "unused", "opaque-deployment");
        for model in ["gpt-6-astra", "gpt-6.1-sol-2026-09-01"] {
            for parallel in [None, Some(true), Some(false)] {
                for choice in [
                    ToolChoice::Auto,
                    ToolChoice::None,
                    ToolChoice::Required,
                    ToolChoice::Tool {
                        name: "lookup".into(),
                    },
                ] {
                    let mut request = crate::tools::policy::test_request();
                    request.model = model.into();
                    request.tool_choice = Some(choice);
                    request.parallel_tool_calls = parallel;
                    assert!(
                        provider
                            .chat(request.clone())
                            .await
                            .err()
                            .unwrap()
                            .to_string()
                            .contains("Responses API")
                    );
                    assert!(
                        provider
                            .stream_chat(request)
                            .await
                            .err()
                            .unwrap()
                            .to_string()
                            .contains("Responses API")
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn deployment_routing_preserves_confirmed_controls_for_arbitrary_model_in_both_modes() {
        let id = "quartz-custom-788";
        let mut request = crate::generation::test_request(id);
        for stream in [false, true] {
            let body = serde_json::to_value(
                AzureOpenAiProvider::build_chat_request_with_catalog(
                    &request,
                    vec![],
                    stream,
                    None,
                )
                .unwrap(),
            )
            .unwrap();
            assert!(body.get("reasoning_effort").is_none());
            request.reasoning = Some(ReasoningConfig::Effort(ReasoningEffort::High));
            assert!(
                AzureOpenAiProvider::build_chat_request_with_catalog(
                    &request,
                    vec![],
                    stream,
                    None
                )
                .is_err()
            );
            request.reasoning = None;
        }
        let facts = [
            ("effort.high".into(), Some(true)),
            ("effort.none".into(), Some(true)),
        ]
        .into_iter()
        .collect();
        crate::generation::with_native_reasoning(
            "azure_openai",
            true,
            [(id.into(), facts)].into_iter().collect(),
            async {
                for version in ["v1", "2024-08-01-preview"] {
                    let provider = AzureOpenAiProvider::with_api_version(
                        "fixture-key",
                        "fixture-resource",
                        "production-deployment",
                        version,
                    );
                    for stream in [false, true] {
                        for (selection, expected) in [
                            (ReasoningConfig::Disabled, "none"),
                            (ReasoningConfig::Effort(ReasoningEffort::High), "high"),
                        ] {
                            request.reasoning = Some(selection);
                            let body = serde_json::to_value(
                                provider
                                    .build_deployment_chat_request(&request, vec![], stream)
                                    .unwrap(),
                            )
                            .unwrap();
                            if version == "v1" {
                                assert_eq!(body["model"], "production-deployment");
                            } else {
                                assert!(body.get("model").is_none());
                                assert!(provider.chat_completions_url().contains(
                                    "/deployments/production-deployment/chat/completions"
                                ));
                            }
                            assert_eq!(body["max_completion_tokens"], 1024);
                            assert!(body.get("max_tokens").is_none());
                            assert_eq!(body["reasoning_effort"], expected);
                            assert_eq!(body["stream"], stream);
                            assert_eq!(body.get("stream_options").is_some(), stream);
                        }
                    }
                }
            },
        )
        .await;
    }

    #[test]
    fn deployment_route_validates_required_configuration_and_version() {
        let unconfigured = AzureOpenAiProvider::new("dummy-key", "", "");
        assert!(unconfigured.validate_connection(true).is_err());
        let provider = AzureOpenAiProvider::with_base_url_and_timeout_policy(
            "dummy-key",
            "",
            "team/deploy +?",
            "https://example.test/proxy/",
            ProviderTimeoutPolicy::default(),
        )
        .with_version_override(Some("2025-04-01-preview"));
        assert!(provider.validate_connection(true).is_ok());
        assert_eq!(
            provider.chat_completions_url(),
            "https://example.test/proxy/openai/deployments/team%2Fdeploy%20%2B%3F/chat/completions?api-version=2025-04-01-preview"
        );
        for version in ["", "2024-10-21&x=y", "2024/10/21"] {
            let invalid = AzureOpenAiProvider::with_api_version(
                "dummy-key",
                "resource",
                "deployment",
                version,
            );
            assert!(invalid.validate_connection(true).is_err());
        }
        assert!(
            AzureOpenAiProvider::new("dummy-key", "resource.invalid", "deployment")
                .validate_connection(true)
                .is_err()
        );
        assert!(
            AzureOpenAiProvider::new("dummy-key", "resource", "")
                .validate_connection(true)
                .is_err()
        );
    }

    #[test]
    fn v1_prefix_and_legacy_version_keep_deployment_in_the_right_place() {
        let v1 = AzureOpenAiProvider::with_base_url_and_timeout_policy(
            "dummy-key",
            "",
            "named-deployment",
            "https://example.test/openai/v1/",
            ProviderTimeoutPolicy::default(),
        );
        assert!(v1.validate_connection(true).is_ok());
        assert_eq!(
            v1.chat_completions_url(),
            "https://example.test/openai/v1/chat/completions"
        );
        assert_eq!(v1.models_url(), "https://example.test/openai/v1/models");
        assert_eq!(v1.deployment_model().as_deref(), Some("named-deployment"));
        let legacy = AzureOpenAiProvider::with_api_version(
            "dummy-key",
            "resource",
            "named-deployment",
            "2024-08-01-preview",
        );
        assert!(legacy.validate_connection(true).is_ok());
        assert_eq!(
            legacy.chat_completions_url(),
            "https://resource.openai.azure.com/openai/deployments/named-deployment/chat/completions?api-version=2024-08-01-preview"
        );
        assert_eq!(legacy.deployment_model(), None);
        assert!(
            v1.with_version_override(Some("2024-08-01-preview"))
                .validate_connection(true)
                .is_err()
        );
    }

    #[test]
    fn custom_gateway_root_routes_chat_and_models_without_resource_name() {
        let provider = AzureOpenAiProvider::with_base_url_and_timeout_policy(
            "key",
            "unused-resource",
            "deployment",
            "http://localhost:8080/team/",
            ProviderTimeoutPolicy::default(),
        );
        assert_eq!(
            provider.chat_completions_url(),
            "http://localhost:8080/team/openai/v1/chat/completions"
        );
        assert_eq!(
            provider.models_url(),
            "http://localhost:8080/team/openai/v1/models"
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

        let provider = AzureOpenAiProvider::new("key", "res", "deploy");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = AzureOpenAiProvider::convert_messages(&prepared).unwrap();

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
        let provider = AzureOpenAiProvider::new("key", "res", "deploy");
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = AzureOpenAiProvider::convert_messages(&prepared).unwrap();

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
    fn provider_capabilities() {
        let provider = AzureOpenAiProvider::new("key", "res", "deploy");
        let caps = provider.capabilities();
        assert!(caps.streaming);
        assert!(caps.vision);
    }

    #[test]
    fn default_configuration_and_chat_endpoint() {
        let provider = AzureOpenAiProvider::new("key", "my-resource", "gpt-4o");
        assert_eq!(provider.api_key, "key");
        assert_eq!(provider.resource_name, "my-resource");
        assert_eq!(provider.deployment_name, "gpt-4o");
        assert_eq!(provider.api_version, DEFAULT_API_VERSION);
        assert_eq!(
            provider.chat_completions_url(),
            "https://my-resource.openai.azure.com/openai/v1/chat/completions"
        );
    }
}

#[cfg(test)]
mod wire_contract_tests {
    use super::*;
    type WireProvider = AzureOpenAiProvider;
    fn wire_provider() -> WireProvider {
        WireProvider::new("fixture", "fixture-resource", "fixture-deployment")
    }
    include!("wire_tests/chat.rs");
}

#[cfg(test)]
mod cache_routing_tests {
    use super::*;
    use crate::{ChatMessage, traits::Provider};
    use serde_json::json;

    #[tokio::test]
    async fn native_chat_cache_key_respects_deployment_route_and_native_false() {
        let provider = AzureOpenAiProvider::new("fixture-key", "fixture-resource", "opaque-alias");
        assert!(provider.cache_routing_key("fixture-model").is_none());
        crate::prompt_cache::scope("azure-cache-workspace", "owner", "main", async {
            let key = provider.cache_routing_key("fixture-model").unwrap();
            assert_eq!(
                provider.cache_routing_key("different-base-model"),
                Some(key.clone())
            );
            for version in ["v1", "2024-10-21"] {
                let provider = AzureOpenAiProvider::with_api_version(
                    "fixture-key",
                    "fixture-resource",
                    "opaque-alias",
                    version,
                );
                let mut previous = None;
                for stream in [false, true] {
                    let request =
                        super::super::history_test_support::request(vec![ChatMessage::user(
                            "hello",
                        )]);
                    let prepared = crate::attachments::prepare_messages_for_provider(
                        provider.name(),
                        &provider.capabilities(),
                        &request.messages,
                    )
                    .unwrap();
                    let body = serde_json::to_value(
                        provider
                            .build_prepared_chat_request(request, stream, prepared)
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(body["prompt_cache_key"].as_str().unwrap().len(), 64);
                    if let Some(previous) = previous.as_ref() {
                        assert_eq!(&body["prompt_cache_key"], previous);
                    }
                    previous = Some(body["prompt_cache_key"].clone());
                    assert_eq!(body["stream"], stream);
                    if version == "v1" {
                        assert_eq!(body["model"], "opaque-alias");
                    } else {
                        assert!(body.get("model").is_none());
                    }
                    assert!(body.get("prompt_cache_options").is_none());
                }
            }
            for changed in [
                AzureOpenAiProvider::new("other-key", "fixture-resource", "opaque-alias"),
                AzureOpenAiProvider::new("fixture-key", "other-resource", "opaque-alias"),
                AzureOpenAiProvider::new("fixture-key", "fixture-resource", "other-deployment"),
            ] {
                assert_ne!(
                    changed.cache_routing_key("fixture-model"),
                    Some(key.clone())
                );
            }
            let proxy = AzureOpenAiProvider::with_base_url_and_timeout_policy(
                "fixture-key",
                "unused",
                "opaque-alias",
                "https://proxy.example",
                Default::default(),
            );
            assert!(proxy.cache_routing_key("fixture-model").is_none());
            let catalog = crate::generation::test_catalog_model(
                "azure-openai",
                "fixture-model",
                "gpt-4o",
                json!({"compat":{"supportsPromptCacheKey":false}}),
            );
            let model = catalog
                .model("azure-openai", "fixture-model")
                .unwrap()
                .clone();
            crate::generation::with_native_models(
                "azure_openai",
                true,
                [("fixture-model".into(), model)].into_iter().collect(),
                async {
                    assert!(provider.cache_routing_key("fixture-model").is_none());
                },
            )
            .await;
        })
        .await;
    }
}
