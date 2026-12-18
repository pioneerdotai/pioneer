use crate::attachments::{
    PreparedProviderMessages, attachment_bytes, ensure_no_unrendered_attachments,
    prepare_messages_for_provider_async,
};
use crate::failure::ResponseProtocolError;
use crate::tools::stream::IncrementalLineDecoder;
use crate::types::{
    ChatRequest, ChatResponse, InputContentType, InputTypeSupport, ProviderCapabilities,
    ProviderInputCapabilities, ProviderTermination, ProviderTimeoutPolicy, ProviderToolCall, Role,
    StreamChunk, TokenUsage, ToolDefinition,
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

pub(crate) const DEFAULT_BASE_URL: &str = "http://localhost:11434";

pub struct OllamaProvider {
    base_url: String,
    timeout_policy: ProviderTimeoutPolicy,
    client: Client,
}

// ── Ollama API request types ───────────────────────────────────────────────

#[derive(Debug, Serialize)]
struct OllamaChatRequest {
    model: String,
    messages: Vec<OllamaMessage>,
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<OllamaToolDefinition>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    options: Option<OllamaOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    think: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize)]
struct OllamaMessage {
    role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thinking: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    images: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_calls: Option<Vec<OllamaToolCall>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OllamaToolDefinition {
    #[serde(rename = "type")]
    kind: String,
    function: OllamaToolFunctionDefinition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OllamaToolFunctionDefinition {
    name: String,
    description: String,
    parameters: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OllamaToolCall {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    function: OllamaToolFunctionCall,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OllamaToolFunctionCall {
    name: String,
    #[serde(deserialize_with = "deserialize_tool_arguments")]
    arguments: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct OllamaOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    num_predict: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct OllamaShowResponse {
    // Modern servers expose supported controls. Older versions omit this;
    // omission must never be interpreted as support for false or an effort.
    thinking: Option<OllamaThinking>,
    // /api/show also supplies the instance's explicit input capabilities.
    #[serde(default)]
    capabilities: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct OllamaThinking {
    #[serde(default)]
    values: serde_json::Value,
    #[serde(default, rename = "default")]
    default_value: Option<serde_json::Value>,
}

impl OllamaThinking {
    fn values(&self) -> Option<&[serde_json::Value]> {
        self.values
            .as_array()
            .filter(|values| {
                values
                    .iter()
                    .all(|value| value.is_boolean() || value.is_string())
            })
            .map(Vec::as_slice)
    }
}

// ── Ollama API response types ──────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct OllamaResponse<M> {
    #[serde(default, rename = "type")]
    event_type: OllamaEventType,
    #[serde(default)]
    message: crate::tools::parse::DeferredResponseField<M>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    done: crate::tools::parse::DeferredResponseField<bool>,
    #[serde(default)]
    done_reason: crate::tools::parse::DeferredResponseField<Option<String>>,
    #[serde(default)]
    prompt_eval_count: Option<u64>,
    #[serde(default)]
    prompt_eval_cached_count: Option<u64>,
    #[serde(default)]
    eval_count: Option<u64>,
}

type OllamaChatResponse = OllamaResponse<Option<OllamaResponseMessage>>;
type OllamaStreamChunk = OllamaResponse<OllamaResponseMessage>;

#[derive(Debug, Default, Deserialize)]
struct OllamaResponseMessage {
    #[serde(default)]
    content: Option<String>,
    /// Thinking/reasoning output from models like DeepSeek-R1, Qwen3.
    #[serde(default)]
    thinking: Option<String>,
    #[serde(default)]
    tool_calls: Option<Vec<OllamaToolCall>>,
}

// ── List models response types ─────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct OllamaTagsResponse {
    #[serde(default)]
    models: Vec<OllamaModelEntry>,
}

#[derive(Debug, Deserialize)]
struct OllamaModelEntry {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    details: Option<OllamaModelDetails>,
}

#[derive(Debug, Deserialize)]
struct OllamaModelDetails {
    #[serde(default)]
    family: Option<String>,
    #[serde(default)]
    parameter_size: Option<String>,
    #[serde(default)]
    quantization_level: Option<String>,
}

fn apply_show_input(model: &mut ProviderModelInfo, response: OllamaShowResponse) {
    if let Some(thinking) = response.thinking {
        use pioneer_protocol::{ProviderModelReasoningCapabilities, ReasoningCapabilitySource};
        let mut native = std::collections::BTreeMap::new();
        let values = thinking.values();
        native.insert("effort.enum".into(), values.map(|_| true));
        let mut effort_options = Vec::new();
        if let Some(values) = values {
            for value in values {
                let effort = if *value == serde_json::json!(false) {
                    Some("none")
                } else {
                    value
                        .as_str()
                        .and_then(crate::ReasoningEffort::canonical_value)
                };
                if let Some(effort) = effort {
                    native.insert(format!("effort.{effort}"), Some(true));
                    if !effort_options.iter().any(|option| option == effort) {
                        effort_options.push(effort.to_owned());
                    }
                }
            }
        }
        // A published default is independent of selector completeness and
        // does not add a selectable effort.
        let default_effort = thinking
            .default_value
            .as_ref()
            .and_then(serde_json::Value::as_str)
            .map(|value| {
                crate::ReasoningEffort::canonical_value(value)
                    .unwrap_or(value)
                    .to_owned()
            });
        if let Some(default) = &default_effort {
            native.insert(format!("default_effort.{default}"), Some(true));
        }
        if let Some(default) = thinking
            .default_value
            .as_ref()
            .and_then(serde_json::Value::as_bool)
        {
            native.insert("default_enabled".into(), Some(default));
        }
        let supported = values.and_then(|values| {
            (!effort_options.is_empty() || values.contains(&serde_json::json!(true)))
                .then_some(true)
        });
        if let Some(supported) = supported {
            native.insert("reasoning.supported".into(), Some(supported));
        }
        model.capabilities.thinking = values.and_then(|values| {
            (values.contains(&serde_json::json!(true))
                || effort_options.iter().any(|effort| effort != "none"))
            .then_some(true)
        });
        model.capabilities.reasoning = Some(ProviderModelReasoningCapabilities {
            native,
            supported,
            effort_options,
            default_effort,
            source: Some(ReasoningCapabilitySource::ProviderMetadata),
            ..Default::default()
        });
    }
    if let Some(capabilities) = response.capabilities {
        model.capabilities.decision = capabilities
            .iter()
            .any(|v| matches!(v.as_str(), "decision" | "decisions" | "systemone"))
            .then_some(true);
        // The existing /api/show read supplies this closed capability list.
        // /api/tags membership alone says nothing about the /api/chat route.
        model.capabilities.chat = Some(capabilities.iter().any(|v| v == "completion"));
        // Ollama lists image generation separately from vision (image input).
        if capabilities
            .iter()
            .any(|v| matches!(v.as_str(), "image" | "image_generation"))
        {
            model.capabilities.output_modalities = Some(vec!["image".into()]);
        }
        let vision = capabilities.iter().any(|v| v == "vision");
        model.capabilities.vision = Some(vision);
        // This native Chat renderer accepts text and images; audio products
        // do not become /api/chat attachments.
        model.capabilities.input_modalities = Some(if vision {
            vec!["text".into(), "image".into()]
        } else {
            vec!["text".into()]
        });
    }
}

// ── Streaming response types ───────────────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
enum OllamaEventType {
    #[default]
    #[serde(skip)]
    Unspecified,
    #[serde(rename = "error")]
    Error,
}

impl OllamaEventType {
    fn validate_outcome(&self, error: Option<&str>) -> Result<()> {
        crate::failure::require_error_payload(
            matches!(self, Self::Error) || error.is_some(),
            error.is_some_and(|message| !message.trim().is_empty()),
        )?;
        if error.is_some() {
            return Err(crate::failure::NativeResponseStatusError::new("Ollama", None).into());
        }
        Ok(())
    }
}

impl<M: serde::de::DeserializeOwned + Default> OllamaResponse<M> {
    fn usage(&self) -> Option<TokenUsage> {
        OllamaProvider::token_usage(
            self.prompt_eval_count,
            self.prompt_eval_cached_count,
            self.eval_count,
        )
    }

    fn decode(&self) -> Result<(M, bool, Option<String>)> {
        let outcome = || -> Result<_> {
            self.event_type.validate_outcome(self.error.as_deref())?;
            Ok((
                self.message.decode()?,
                self.done.decode()?,
                self.done_reason.decode()?,
            ))
        };
        outcome().map_err(|error| match self.usage() {
            Some(usage) => crate::usage::with_error_usage(error, &usage),
            None => error,
        })
    }
}

// ── Implementation ─────────────────────────────────────────────────────────

impl OllamaProvider {
    pub fn new() -> Self {
        Self::with_timeout_policy(ProviderTimeoutPolicy::default())
    }

    pub fn with_timeout_policy(timeout_policy: ProviderTimeoutPolicy) -> Self {
        Self::with_base_url_and_timeout_policy(DEFAULT_BASE_URL, timeout_policy)
    }

    pub fn with_base_url(base_url: impl Into<String>) -> Self {
        Self::with_base_url_and_timeout_policy(base_url, ProviderTimeoutPolicy::default())
    }

    pub fn with_base_url_and_timeout_policy(
        base_url: impl Into<String>,
        timeout_policy: ProviderTimeoutPolicy,
    ) -> Self {
        let base_url = normalize_base_url(base_url.into());

        Self {
            base_url,
            timeout_policy,
            client: crate::http::build_client(timeout_policy),
        }
    }

    fn convert_messages(prepared: &PreparedProviderMessages) -> Result<Vec<OllamaMessage>> {
        crate::tools::policy::ordered_tool_results(&prepared.messages)
            .into_iter()
            .map(|message_index| {
                let m = &prepared.messages[message_index];
                let mut images = Vec::new();
                for attachment in prepared.attachments_for_message(message_index) {
                    match attachment.kind {
                        InputContentType::Image => {
                            images.push(BASE64.encode(attachment_bytes(attachment)?));
                        }
                        _ => {
                            return Err(anyhow!(
                                "provider `ollama` only supports image attachments on /api/chat"
                            ));
                        }
                    }
                }

                Ok(OllamaMessage {
                    role: match m.role {
                        Role::System => "system".into(),
                        Role::User => "user".into(),
                        Role::Assistant => "assistant".into(),
                        Role::Tool => "tool".into(),
                    },
                    content: if m.content.is_empty() && m.tool_calls.is_some() {
                        None
                    } else {
                        Some(m.content.clone())
                    },
                    thinking: (m.role == Role::Assistant)
                        .then(|| m.reasoning_content.clone())
                        .flatten(),
                    images: (!images.is_empty()).then_some(images),
                    tool_name: (m.role == Role::Tool).then(|| m.name.clone()).flatten(),
                    // Native Message.ToolCallID is optional; preserve an existing result ID.
                    tool_call_id: (m.role == Role::Tool)
                        .then(|| m.tool_call_id.clone())
                        .flatten(),
                    tool_calls: m
                        .tool_calls
                        .as_ref()
                        .map(|tool_calls| {
                            tool_calls
                                .iter()
                                .map(|call| {
                                    Ok(OllamaToolCall {
                                        id: Some(call.id.clone()),
                                        function: OllamaToolFunctionCall {
                                            name: call.name.clone(),
                                            arguments: parse_tool_arguments(
                                                call.arguments.as_str(),
                                            )?,
                                        },
                                    })
                                })
                                .collect::<Result<Vec<_>>>()
                        })
                        .transpose()?,
                })
            })
            .collect::<Result<Vec<_>>>()
    }

    fn convert_tools(tools: &[ToolDefinition]) -> Vec<OllamaToolDefinition> {
        tools
            .iter()
            .map(|tool| OllamaToolDefinition {
                kind: "function".to_owned(),
                function: OllamaToolFunctionDefinition {
                    name: tool.name.clone(),
                    description: tool.description.clone(),
                    parameters: tool.parameters.clone(),
                },
            })
            .collect()
    }

    fn convert_tool_calls(tool_calls: Vec<OllamaToolCall>) -> Vec<ProviderToolCall> {
        Self::convert_tool_calls_with_offset(tool_calls, 0)
    }

    fn convert_tool_calls_with_offset(
        tool_calls: Vec<OllamaToolCall>,
        offset: usize,
    ) -> Vec<ProviderToolCall> {
        tool_calls
            .into_iter()
            .enumerate()
            .map(|(index, call)| ProviderToolCall {
                id: call
                    .id
                    .unwrap_or_else(|| format!("call_{}", offset + index + 1)),
                name: call.function.name,
                arguments: call.function.arguments.to_string(),
            })
            .collect()
    }

    fn chat_url(&self) -> String {
        format!("{}/api/chat", self.base_url)
    }

    fn tags_url(&self) -> String {
        format!("{}/api/tags", self.base_url)
    }

    fn build_options(request: &ChatRequest) -> Option<OllamaOptions> {
        let options = OllamaOptions {
            temperature: request.temperature,
            num_predict: request.max_tokens,
        };
        if options.temperature.is_some() || options.num_predict.is_some() {
            Some(options)
        } else {
            None
        }
    }

    fn resolve_think(
        request: &ChatRequest,
        metadata: Option<&OllamaThinking>,
    ) -> Result<Option<serde_json::Value>> {
        let catalog = crate::generation::uses_public_catalog("ollama")
            .then(|| crate::catalog::model_catalog().ok())
            .flatten();
        Self::resolve_think_with_catalog(request, metadata, catalog.as_deref())
    }

    fn resolve_think_with_catalog(
        request: &ChatRequest,
        metadata: Option<&OllamaThinking>,
        catalog: Option<&crate::catalog::ModelCatalog>,
    ) -> Result<Option<serde_json::Value>> {
        use crate::types::{ReasoningConfig, ReasoningEffort};
        let Some(reasoning) = request.reasoning else {
            return Ok(None);
        };
        if let Some(values) = metadata.and_then(OllamaThinking::values) {
            let value = if crate::generation::selected_off(Some(reasoning)) {
                if values.contains(&serde_json::json!(false)) {
                    serde_json::json!(false)
                } else {
                    values
                        .iter()
                        .find(|value| {
                            value.as_str().and_then(ReasoningEffort::canonical_value)
                                == Some("none")
                        })
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!(false))
                }
            } else {
                let ReasoningConfig::Effort(effort) = reasoning else {
                    unreachable!()
                };
                values
                    .iter()
                    .find(|value| {
                        value.as_str().and_then(ReasoningEffort::canonical_value)
                            == Some(effort.as_str())
                    })
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!(effort.as_str()))
            };
            anyhow::ensure!(
                values.contains(&value),
                "Ollama server/model does not advertise selected think control {value} in /api/show; upgrade the server or select a supported setting"
            );
            return Ok(Some(value));
        }
        let model = catalog.and_then(|catalog| catalog.model("ollama", &request.model));
        anyhow::ensure!(
            model.is_none_or(|model| model.reasoning),
            "Ollama model does not support reasoning controls"
        );
        if !crate::generation::selected_off(request.reasoning) {
            anyhow::ensure!(
                model
                    .and_then(|model| model.metadata.get("compat"))
                    .is_none_or(|compat| compat["supportsReasoningEffort"] != false),
                "Ollama model explicitly does not support reasoning effort"
            );
        }
        let key = match reasoning {
            ReasoningConfig::Disabled | ReasoningConfig::Effort(ReasoningEffort::None) => "off",
            ReasoningConfig::Effort(effort) => effort.as_str(),
        };
        let mapped = model
            .and_then(|model| model.metadata.get("thinkingLevelMap"))
            .and_then(|map| map.get(key));
        let value = if let Some(mapped) = mapped {
            Some(mapped.clone())
        } else {
            let effort = if key == "off" { "none" } else { key };
            model
                .and_then(|model| model.metadata.get("sourceGeneration"))
                .and_then(|source| source["reasoningOptions"].as_array())
                .filter(|options| {
                    options
                        .iter()
                        .filter(|option| option["type"] == "effort")
                        .flat_map(|option| option["values"].as_array().into_iter().flatten())
                        .any(|value| value.as_str() == Some(effort))
                })
                .map(|_| serde_json::json!(effort))
        };
        let value = value.filter(|value| {
            if key == "off" { *value == serde_json::json!(false) || *value == serde_json::json!("none") }
            else { value.as_str().is_some_and(|effort| crate::ReasoningEffort::from_str(effort).is_some() && effort != "none") }
        }).ok_or_else(|| anyhow!("Ollama server/model has no confirmed mapping for selected think control `{key}` in /api/show or the existing catalog"))?;
        Ok(Some(value))
    }

    async fn thinking_for_request(
        &self,
        request: &ChatRequest,
    ) -> Result<Option<serde_json::Value>> {
        crate::generation::validate_cap("ollama", request)?;
        if request.reasoning.is_none() {
            return Ok(None);
        }
        let response = crate::http::non_stream_request(
            self.client
                .post(format!("{}/api/show", self.base_url))
                .json(&serde_json::json!({"model":request.model})),
            self.timeout_policy,
        )
        .send()
        .await?;
        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }
        let metadata: OllamaShowResponse = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_model_metadata",
        )
        .await?;
        Self::resolve_think(request, metadata.thinking.as_ref())
    }

    fn build_chat_request(
        request: &ChatRequest,
        prepared: &PreparedProviderMessages,
        stream: bool,
        think: Option<serde_json::Value>,
    ) -> Result<OllamaChatRequest> {
        crate::generation::validate_cap("ollama", request)?;
        Ok(OllamaChatRequest {
            model: request.model.clone(),
            messages: Self::convert_messages(prepared)?,
            stream,
            tools: request
                .tools
                .as_ref()
                .map(|tools| Self::convert_tools(tools)),
            options: Self::build_options(request),
            think,
        })
    }

    async fn api_error(response: reqwest::Response) -> anyhow::Error {
        crate::http::provider_api_error(response, "Ollama").await
    }
}

// Native ToolCallFunctionArguments is map-backed, unlike Chat's string arguments.
fn require_tool_arguments(arguments: serde_json::Value) -> Result<serde_json::Value> {
    if !arguments.is_object() {
        return Err(anyhow!("Ollama function arguments must be a JSON object"));
    }
    Ok(arguments)
}

fn parse_tool_arguments(raw: &str) -> Result<serde_json::Value> {
    let arguments = serde_json::from_str(raw).map_err(|_| {
        anyhow!("Ollama function arguments must be valid JSON containing an object")
    })?;
    require_tool_arguments(arguments)
}

// Shared by ordinary JSON and each native NDJSON response message. Missing args
// remain a missing required field; explicit null is not normalized into {}.
fn deserialize_tool_arguments<'de, D>(
    deserializer: D,
) -> std::result::Result<serde_json::Value, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let arguments = serde_json::Value::deserialize(deserializer)?;
    require_tool_arguments(arguments).map_err(serde::de::Error::custom)
}

/// Normalize the base URL by stripping trailing `/api` and trailing `/`.
fn normalize_base_url(mut url: String) -> String {
    // Strip trailing slashes first
    while url.ends_with('/') {
        url.pop();
    }
    // Strip trailing /api
    if url.ends_with("/api") {
        url.truncate(url.len() - 4);
    }
    // Strip any trailing slashes again after removing /api
    while url.ends_with('/') {
        url.pop();
    }
    url
}

// The same decoder is used by HTTP transport and in-memory regression fixtures.
impl OllamaProvider {
    // Ollama /api/chat documents prompt_eval_count as the whole prompt and
    // prompt_eval_cached_count as its cached subset. Older servers omit the
    // latter: absence remains unknown, never an assumed cache miss.
    fn token_usage(
        input: Option<u64>,
        read: Option<u64>,
        output: Option<u64>,
    ) -> Option<TokenUsage> {
        if input.is_none() && read.is_none() && output.is_none() {
            return None;
        }
        Some(TokenUsage {
            input_tokens: input,
            cache_read_input_tokens: read,
            uncached_input_tokens: input.and_then(|total| total.checked_sub(read?)),
            output_tokens: output,
            raw_usage: Some(
                serde_json::json!({"prompt_eval_count":input,"prompt_eval_cached_count":read,"eval_count":output}),
            ),
            semantics: Some("native_eval_counts".into()),
            ..Default::default()
        })
    }
    fn normalize_chat_response(api_response: OllamaChatResponse) -> Result<ChatResponse> {
        let (message, done, done_reason) = api_response.decode()?;
        if !done {
            return Err(ResponseProtocolError("Ollama JSON response is missing done: true").into());
        }
        let message = message.ok_or(ResponseProtocolError(
            "Ollama JSON response is missing its message",
        ))?;
        let usage = api_response.usage();

        let reasoning_content = message.thinking.filter(|t| !t.is_empty());
        let tool_calls = Self::convert_tool_calls(message.tool_calls.unwrap_or_default());
        let mut termination = done_reason
            .as_deref()
            .map(ProviderTermination::from_openai_reason)
            .unwrap_or_else(|| {
                if tool_calls.is_empty() {
                    ProviderTermination::Complete
                } else {
                    ProviderTermination::ToolCalls
                }
            });
        if !tool_calls.is_empty() && termination == ProviderTermination::Complete {
            termination = ProviderTermination::ToolCalls;
        }
        let text = message.content.unwrap_or_default();

        if text.is_empty()
            && tool_calls.is_empty()
            && reasoning_content.as_deref().unwrap_or_default().is_empty()
        {
            return Err(anyhow!("no response from Ollama"));
        }

        Ok(ChatResponse {
            messages: Vec::new(),
            text,
            usage,
            termination,
            reasoning_content,
            tool_calls,
            provider_replay_state: None,
        })
    }

    #[cfg(test)]
    pub(super) fn decode_chat_fixture(value: serde_json::Value) -> Result<ChatResponse> {
        Self::normalize_chat_response(serde_json::from_value(value)?)
    }

    pub(super) fn decode_stream(
        byte_stream: BoxStream<'static, Result<bytes::Bytes>>,
    ) -> BoxStream<'static, Result<StreamChunk>> {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<StreamChunk>>(64);

        tokio::spawn(async move {
            use std::collections::HashSet;

            let mut decoder = IncrementalLineDecoder::default();
            let mut emitted_tool_call_keys = HashSet::new();
            let mut saw_tool_calls = false;
            let mut tool_call_count = 0;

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
                // Ollama streams newline-delimited JSON (not SSE)
                for line in lines {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }

                    match serde_json::from_str::<OllamaStreamChunk>(&line) {
                        Ok(chunk) => {
                            let (message, done, done_reason) = match chunk.decode() {
                                Ok(result) => result,
                                Err(error) => {
                                    let _ = tx.send(Err(error)).await;
                                    return;
                                }
                            };
                            let OllamaResponseMessage {
                                content,
                                thinking,
                                tool_calls,
                            } = message;

                            if let Some(tool_calls) = tool_calls {
                                let count = tool_calls.len();
                                let converted = Self::convert_tool_calls_with_offset(
                                    tool_calls,
                                    tool_call_count,
                                );
                                tool_call_count += count;
                                let mut new_calls = Vec::new();
                                for call in converted {
                                    let key =
                                        format!("{}:{}:{}", call.id, call.name, call.arguments);
                                    if emitted_tool_call_keys.insert(key) {
                                        new_calls.push(call);
                                    }
                                }
                                if !new_calls.is_empty() {
                                    saw_tool_calls = true;
                                    if tx
                                        .send(Ok(StreamChunk::tool_calls(new_calls)))
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                            }
                            if let Some(thinking) = thinking {
                                if !thinking.is_empty() {
                                    if tx.send(Ok(StreamChunk::reasoning(thinking))).await.is_err()
                                    {
                                        return;
                                    }
                                }
                            }
                            if let Some(content) = content {
                                if !content.is_empty() {
                                    if tx.send(Ok(StreamChunk::delta(content))).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            if done {
                                let mut termination = done_reason
                                    .as_deref()
                                    .map(ProviderTermination::from_openai_reason)
                                    .unwrap_or_else(|| {
                                        if saw_tool_calls {
                                            ProviderTermination::ToolCalls
                                        } else {
                                            ProviderTermination::Complete
                                        }
                                    });
                                if saw_tool_calls && termination == ProviderTermination::Complete {
                                    termination = ProviderTermination::ToolCalls;
                                }
                                if tx
                                    .send(Ok(StreamChunk::final_chunk_with(termination)
                                        .with_usage(chunk.usage())))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                                return;
                            }
                        }
                        Err(_) => {
                            if tx
                                .send(Err(
                                    ResponseProtocolError("malformed Ollama NDJSON frame").into()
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
impl crate::traits::Provider for OllamaProvider {
    fn usage_api(&self) -> &'static str {
        "ollama_chat"
    }
    fn usage_route(&self) -> Option<String> {
        crate::usage::route(&self.base_url, "/api/chat")
    }

    fn name(&self) -> &str {
        "ollama"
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
        let think = self.thinking_for_request(&request).await?;
        let api_request = Self::build_chat_request(&request, &prepared, false, think)?;

        let request_builder = self.client.post(self.chat_url()).json(&api_request);
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let api_response: OllamaChatResponse = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;
        Self::normalize_chat_response(api_response)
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
        let think = self.thinking_for_request(&request).await?;
        let api_request = Self::build_chat_request(&request, &prepared, true, think)?;

        let request_builder = self.client.post(self.chat_url()).json(&api_request);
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

    fn decision_inventory(&self) -> Option<crate::decision::Inventory> {
        Some(crate::decision::Inventory {
            wire: crate::decision::Wire::SystemOne,
            independent: false,
        })
    }

    fn decision_endpoint(
        &self,
        _protocol: Option<crate::decision::Wire>,
    ) -> Result<crate::decision::Endpoint> {
        Ok(crate::decision::Endpoint::new(
            &self.base_url,
            "/v1/systemone",
            crate::decision::Wire::SystemOne,
            self.timeout_policy,
            |url| self.client.post(url),
        ))
    }

    async fn list_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let request_builder = self.client.get(self.tags_url());
        let response = crate::http::non_stream_request(request_builder, self.timeout_policy)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(Self::api_error(response).await);
        }

        let api_response: OllamaTagsResponse = crate::http::read_response_json_bounded(
            response,
            Default::default(),
            "provider_response",
        )
        .await?;

        let mut models: Vec<ProviderModelInfo> = api_response
            .models
            .into_iter()
            .map(|m| {
                let id = m
                    .model
                    .clone()
                    .or_else(|| m.name.clone())
                    .unwrap_or_default();
                let description = m.details.as_ref().and_then(|d| {
                    let parts: Vec<String> = [
                        d.parameter_size.as_deref().map(|s| format!("params: {s}")),
                        d.quantization_level
                            .as_deref()
                            .map(|s| format!("quant: {s}")),
                    ]
                    .into_iter()
                    .flatten()
                    .collect();
                    if parts.is_empty() {
                        None
                    } else {
                        Some(parts.join(", "))
                    }
                });

                ProviderModelInfo {
                    service_modes: None,
                    context_authority: None,
                    context_tiers: None,
                    id: id.clone(),
                    name: m.name,
                    description,
                    created: None,
                    provider: "ollama".to_owned(),
                    owned_by: None,
                    limits: ProviderModelLimits::default(),
                    capabilities: ProviderModelCapabilities {
                        streaming: Some(true),
                        tool_calling: None,
                        ..ProviderModelCapabilities::default()
                    },
                    transcription: None,
                    pricing: None,
                    active: Some(true),
                    family: m.details.and_then(|d| d.family),
                    lifecycle_status: None,
                }
            })
            .collect();
        // Only explicit discovery performs metadata reads. Chat/admission never
        // loads a model or discovers implicitly. A failed/missing show contract
        // leaves that model Unknown; there is no family-name vision heuristic.
        for model in &mut models {
            let builder = self
                .client
                .post(format!("{}/api/show", self.base_url))
                .json(&serde_json::json!({"model":model.id}));
            if let Ok(response) = crate::http::non_stream_request(builder, self.timeout_policy)
                .send()
                .await
                && response.status().is_success()
                && let Ok(show) = crate::http::read_response_json_bounded::<OllamaShowResponse>(
                    response,
                    Default::default(),
                    "provider_model_metadata",
                )
                .await
            {
                apply_show_input(model, show);
            }
        }
        Ok(models)
    }

    async fn warmup(&self) -> Result<crate::ProviderWarmupOutcome> {
        self.list_models().await?;
        Ok(crate::ProviderWarmupOutcome::Completed)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn disclosed_tools_keep_prefix_in_serialized_payload() {
        let render = |request: ChatRequest| {
            let request = crate::tools::policy::prepare_request("ollama", request).unwrap();
            let prepared = crate::attachments::prepare_messages_for_provider(
                "ollama",
                &OllamaProvider::new().capabilities(),
                &request.messages,
            )
            .unwrap();
            serde_json::to_value(
                OllamaProvider::build_chat_request(&request, &prepared, false, None).unwrap(),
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
        assert_eq!(body["tools"][0]["function"]["name"], "lookup");
        assert_eq!(body["tools"][1]["function"]["name"], "alpha");
    }

    #[test]
    fn native_think_selector_and_catalog_fallback_agree_with_discovery_and_both_wires() {
        use crate::{ReasoningConfig, ReasoningEffort};
        let id = "quartz-installed-902";
        let provider = OllamaProvider::new();
        for (thinking, options, catalog_effort) in [
            (None, vec!["none", "high"], true),
            (Some(serde_json::json!({})), vec!["none", "high"], true),
            (
                Some(serde_json::json!({"values":null})),
                vec!["none", "high"],
                true,
            ),
            (
                Some(serde_json::json!({"values":[42]})),
                vec!["none", "high"],
                true,
            ),
            (Some(serde_json::json!({"values":[]})), vec![], true),
            (
                Some(serde_json::json!({"values":[true,false],"default":true})),
                vec!["none"],
                true,
            ),
            (
                Some(serde_json::json!({"values":["high"],"default":"high"})),
                vec!["high"],
                true,
            ),
            (
                Some(serde_json::json!({"values":["none","high"]})),
                vec!["none", "high"],
                true,
            ),
            (
                Some(serde_json::json!({"values":[false,"none","high"]})),
                vec!["none", "high"],
                true,
            ),
            (None, vec!["none"], false),
            (
                Some(serde_json::json!({"values":[42]})),
                vec!["none"],
                false,
            ),
            (
                Some(serde_json::json!({"values":["high"]})),
                vec!["high"],
                false,
            ),
            (
                Some(serde_json::json!({"values":[false,"high"]})),
                vec!["none", "high"],
                false,
            ),
        ] {
            let catalog = crate::catalog::ModelCatalog::parse(
                &serde_json::json!({"ollama":{id:{"id":id,"name":id,"provider":"ollama","api":"ollama-chat",
                    "baseUrl":"http://fixture.invalid","contextWindow":32000,"maxTokens":4096,"reasoning":true,
                    "compat":{"supportsReasoningEffort":catalog_effort},
                    "input":["text"],"cost":{},"thinkingLevelMap":{"high":"high","off":"none"}}}}).to_string(),
                &serde_json::json!({"ollama":{id:{"contextWindow":{"kind":"source","expression":"synthetic"},"maxTokens":{"kind":"source","expression":"synthetic"}}}}).to_string(),
            ).unwrap();
            let body =
                serde_json::json!({"thinking":thinking,"capabilities":["completion","vision"]});
            let mut model: ProviderModelInfo = serde_json::from_value(serde_json::json!({
                "id":id,"provider":"ollama","limits":{},"capabilities":{}
            }))
            .unwrap();
            apply_show_input(&mut model, serde_json::from_value(body.clone()).unwrap());
            let mut models = [model];
            catalog.enrich("ollama", &mut models);
            assert_eq!(
                models[0]
                    .capabilities
                    .reasoning
                    .as_ref()
                    .unwrap()
                    .effort_options,
                options
            );
            assert_eq!(models[0].capabilities.vision, Some(true));
            let show: OllamaShowResponse = serde_json::from_value(body).unwrap();
            let native = show.thinking.as_ref().and_then(OllamaThinking::values);
            for selection in [
                None,
                Some(ReasoningConfig::Disabled),
                Some(ReasoningConfig::Effort(ReasoningEffort::None)),
                Some(ReasoningConfig::Effort(ReasoningEffort::High)),
            ] {
                let effort = match selection {
                    None => None,
                    Some(ReasoningConfig::Disabled) => Some(ReasoningEffort::None),
                    Some(ReasoningConfig::Effort(effort)) => Some(effort),
                };
                let mut request = crate::generation::test_request(id);
                request.reasoning = selection;
                for source in [None, Some(&catalog)] {
                    let result = OllamaProvider::resolve_think_with_catalog(
                        &request,
                        show.thinking.as_ref(),
                        source,
                    );
                    let confirmed = effort.is_some_and(|effort| options.contains(&effort.as_str()))
                        && (native.is_some() || source.is_some());
                    assert_eq!(result.is_ok(), effort.is_none() || confirmed);
                    if !catalog_effort
                        && native.is_none()
                        && source.is_some()
                        && effort == Some(ReasoningEffort::High)
                    {
                        assert!(
                            result
                                .as_ref()
                                .unwrap_err()
                                .to_string()
                                .contains("does not support reasoning effort")
                        );
                    }
                    if let Ok(think) = result {
                        let prepared = prepare_messages_for_provider(
                            "ollama",
                            &provider.capabilities(),
                            &request.messages,
                        )
                        .unwrap();
                        for stream in [false, true] {
                            let body = serde_json::to_value(
                                OllamaProvider::build_chat_request(
                                    &request,
                                    &prepared,
                                    stream,
                                    think.clone(),
                                )
                                .unwrap(),
                            )
                            .unwrap();
                            if effort.is_none() {
                                assert!(body.get("think").is_none());
                            } else if effort == Some(ReasoningEffort::None)
                                && native.is_some_and(|values| {
                                    values.contains(&serde_json::json!(false))
                                })
                            {
                                assert_eq!(body["think"], false);
                            } else {
                                assert_eq!(body["think"], effort.unwrap().as_str());
                            }
                            assert_eq!(body["stream"], stream);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn native_default_without_selector_is_preserved_without_creating_effort_choices() {
        use crate::{ReasoningConfig, ReasoningEffort};
        for thinking in [
            serde_json::json!({"default":"high"}),
            serde_json::json!({"values":null,"default":"high"}),
            serde_json::json!({"values":[],"default":"high"}),
        ] {
            let body = serde_json::json!({"thinking":thinking});
            let show: OllamaShowResponse = serde_json::from_value(body.clone()).unwrap();
            let mut model: ProviderModelInfo = serde_json::from_value(serde_json::json!({
                "id":"quartz-default-only-905","provider":"ollama","limits":{},"capabilities":{}
            }))
            .unwrap();
            apply_show_input(&mut model, serde_json::from_value(body).unwrap());
            let reasoning = model.capabilities.reasoning.as_ref().unwrap();
            assert_eq!(reasoning.default_effort.as_deref(), Some("high"));
            assert!(reasoning.effort_options.is_empty());
            assert_eq!(reasoning.supported, None);
            assert_eq!(
                reasoning.native.get("default_effort.high"),
                Some(&Some(true))
            );
            let mut request = crate::generation::test_request(&model.id);
            assert_eq!(
                OllamaProvider::resolve_think_with_catalog(&request, show.thinking.as_ref(), None)
                    .unwrap(),
                None
            );
            request.reasoning = Some(ReasoningConfig::Effort(ReasoningEffort::High));
            assert!(
                OllamaProvider::resolve_think_with_catalog(&request, show.thinking.as_ref(), None)
                    .is_err()
            );
        }
    }

    #[test]
    fn show_completion_proves_chat_without_inferring_it_from_vision_or_tools() {
        for (capabilities, expected) in [
            (serde_json::Value::Null, None),
            (serde_json::json!(["embedding"]), Some(false)),
            (serde_json::json!(["vision", "tools"]), Some(false)),
            (serde_json::json!(["completion"]), Some(true)),
        ] {
            let mut model: ProviderModelInfo = serde_json::from_value(serde_json::json!({
                "id":"local-model", "provider":"ollama", "limits":{}, "capabilities":{}
            }))
            .unwrap();
            let response =
                serde_json::from_value(serde_json::json!({"capabilities":capabilities})).unwrap();
            apply_show_input(&mut model, response);
            assert_eq!(model.capabilities.chat, expected);
        }
    }

    #[test]
    fn native_bodies_preserve_prepared_cap_independent_of_temperature() {
        let provider = OllamaProvider::new();
        let mut request = crate::generation::test_request("qwen3:fixture");
        let prepared = crate::attachments::prepare_messages_for_provider(
            "ollama",
            &provider.capabilities(),
            &request.messages,
        )
        .unwrap();
        for stream in [false, true] {
            let body = serde_json::to_value(
                OllamaProvider::build_chat_request(&request, &prepared, stream, None).unwrap(),
            )
            .unwrap();
            assert_eq!(body["options"]["num_predict"], 1024);
            assert!(body["options"].get("temperature").is_none());
            assert!(body.get("think").is_none());
            assert_eq!(body["stream"], stream);
        }
        request.temperature = Some(0.7);
        let body = serde_json::to_value(
            OllamaProvider::build_chat_request(
                &request,
                &prepared,
                true,
                Some(serde_json::json!(false)),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(body["options"]["num_predict"], 1024);
        assert_eq!(body["options"]["temperature"], serde_json::json!(0.7_f32));
        assert_eq!(body["think"], false);
    }

    #[test]
    fn server_metadata_controls_default_off_and_supported_efforts() {
        let mut request = crate::generation::test_request("an-installed-model-alias");
        assert_eq!(OllamaProvider::resolve_think(&request, None).unwrap(), None);
        let booleans: OllamaShowResponse =
            serde_json::from_str(r#"{"thinking":{"values":[true,false],"default":true}}"#).unwrap();
        let levels: OllamaShowResponse = serde_json::from_str(
            r#"{"thinking":{"values":["low","medium","high"],"default":"medium"}}"#,
        )
        .unwrap();
        for off in [
            crate::types::ReasoningConfig::Disabled,
            crate::types::ReasoningConfig::Effort(crate::types::ReasoningEffort::None),
        ] {
            request.reasoning = Some(off);
            assert_eq!(
                OllamaProvider::resolve_think(&request, booleans.thinking.as_ref()).unwrap(),
                Some(serde_json::json!(false))
            );
            assert!(OllamaProvider::resolve_think(&request, levels.thinking.as_ref()).is_err());
            assert!(OllamaProvider::resolve_think(&request, None).is_err());
        }
        request.reasoning = Some(crate::types::ReasoningConfig::Effort(
            crate::types::ReasoningEffort::High,
        ));
        assert_eq!(
            OllamaProvider::resolve_think(&request, levels.thinking.as_ref()).unwrap(),
            Some(serde_json::json!("high"))
        );
        assert!(OllamaProvider::resolve_think(&request, booleans.thinking.as_ref()).is_err());
        request.reasoning = Some(crate::types::ReasoningConfig::Effort(
            crate::types::ReasoningEffort::Max,
        ));
        assert!(OllamaProvider::resolve_think(&request, levels.thinking.as_ref()).is_err());
        let explicit_none: OllamaShowResponse =
            serde_json::from_str(r#"{"thinking":{"values":["none","high"]}}"#).unwrap();
        request.reasoning = Some(crate::types::ReasoningConfig::Effort(
            crate::types::ReasoningEffort::None,
        ));
        assert_eq!(
            OllamaProvider::resolve_think(&request, explicit_none.thinking.as_ref()).unwrap(),
            Some(serde_json::json!("none"))
        );
        request.reasoning = Some(crate::types::ReasoningConfig::Disabled);
        assert_eq!(
            OllamaProvider::resolve_think(&request, explicit_none.thinking.as_ref()).unwrap(),
            Some(serde_json::json!("none"))
        );
        let mut model: ProviderModelInfo = serde_json::from_value(serde_json::json!({
            "id":"quartz-installed-904","provider":"ollama","limits":{},"capabilities":{}
        }))
        .unwrap();
        apply_show_input(&mut model, levels);
        let reasoning = model.capabilities.reasoning.as_ref().unwrap();
        assert_eq!(reasoning.default_effort.as_deref(), Some("medium"));
        assert_eq!(reasoning.effort_options, vec!["low", "medium", "high"]);
    }
    use super::*;
    use crate::attachments::{prepare_messages_for_provider, prepare_messages_for_provider_model};
    use crate::traits::Provider;
    use crate::types::{ChatMessage, ProviderReplayState};

    #[test]
    fn legacy_name_order_projection_preserves_canonical_ids() {
        let provider = OllamaProvider::new();
        let mut assistant = crate::ChatMessage::assistant("");
        assistant.tool_calls = Some(vec![
            ProviderToolCall {
                id: "first".into(),
                name: "lookup".into(),
                arguments: "{}".into(),
            },
            ProviderToolCall {
                id: "second".into(),
                name: "lookup".into(),
                arguments: "{}".into(),
            },
        ]);
        let messages = vec![
            assistant,
            crate::ChatMessage::tool_result("second", "lookup", "second-result"),
            crate::ChatMessage::tool_result("first", "lookup", "first-result"),
        ];
        let mut prepared = crate::attachments::prepare_messages_for_provider(
            "ollama",
            &provider.capabilities(),
            &messages,
        )
        .unwrap();
        crate::tools::policy::prepare_history("ollama", &mut prepared.messages).unwrap();
        let wire = OllamaProvider::convert_messages(&prepared).unwrap();
        assert_eq!(wire[1].content.as_deref(), Some("first-result"));
        assert_eq!(wire[2].content.as_deref(), Some("second-result"));
        assert_eq!(wire[1].tool_call_id.as_deref(), Some("first"));
        assert_eq!(wire[2].tool_call_id.as_deref(), Some("second"));
        assert_eq!(
            serde_json::to_value(&wire[1]).unwrap()["tool_name"],
            "lookup"
        );
        assert_eq!(messages[1].tool_call_id.as_deref(), Some("second"));
    }

    #[test]
    fn active_foreign_replay_is_rejected_before_ollama_serializer_can_ignore_it() {
        let provider = OllamaProvider::new();
        let mut message = ChatMessage::assistant("partial");
        message.provider_replay_state = Some(ProviderReplayState::for_model(
            "openrouter",
            "source-model",
            serde_json::json!({"opaque":"state"}),
        ));
        let error = prepare_messages_for_provider_model(
            provider.name(),
            "local-target",
            &provider.capabilities(),
            &[message],
        )
        .expect_err("foreign active replay must fail before Ollama wire conversion");
        assert!(
            error
                .downcast_ref::<crate::history::IncompatibleProviderReplayContinuation>()
                .is_some()
        );
    }

    #[test]
    fn chat_url_with_custom_base() {
        let provider = OllamaProvider::with_base_url("http://remote:9999");
        assert_eq!(provider.chat_url(), "http://remote:9999/api/chat");
    }

    #[test]
    fn custom_gateway_prefix_routes_chat_and_tags() {
        let provider = OllamaProvider::with_base_url("http://localhost:11434/team/api/");
        assert_eq!(provider.chat_url(), "http://localhost:11434/team/api/chat");
        assert_eq!(provider.tags_url(), "http://localhost:11434/team/api/tags");
    }

    #[test]
    fn convert_messages_maps_roles() {
        let mut assistant = ChatMessage::assistant("Hi!");
        assistant.reasoning_content = Some("local thinking".to_owned());
        let messages = vec![
            ChatMessage::system("Be helpful"),
            ChatMessage::user("Hello"),
            assistant,
        ];

        let provider = OllamaProvider::new();
        let prepared = prepare_messages_for_provider(
            provider.name(),
            &provider.capabilities(),
            messages.as_slice(),
        )
        .unwrap();
        let api_messages = OllamaProvider::convert_messages(&prepared).unwrap();

        assert_eq!(api_messages.len(), 3);
        assert_eq!(api_messages[0].role, "system");
        assert_eq!(api_messages[0].content.as_deref(), Some("Be helpful"));
        assert_eq!(api_messages[1].role, "user");
        assert_eq!(api_messages[2].role, "assistant");
        assert_eq!(api_messages[2].thinking.as_deref(), Some("local thinking"));
    }

    #[test]
    fn request_serializes_without_options() {
        let request = OllamaChatRequest {
            think: None,
            model: "llama3".into(),
            messages: vec![OllamaMessage {
                role: "user".into(),
                content: Some("Hello".into()),
                thinking: None,
                images: None,
                tool_name: None,
                tool_call_id: None,
                tool_calls: None,
            }],
            stream: false,
            tools: None,
            options: None,
        };

        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"model\":\"llama3\""));
        assert!(json.contains("\"stream\":false"));
        assert!(!json.contains("options"));
    }

    #[test]
    fn response_deserializes() {
        let json = r#"{
            "message": {"role": "assistant", "content": "Hello from Ollama"},
            "prompt_eval_count": 25,
            "eval_count": 40
        }"#;
        let response: OllamaChatResponse = serde_json::from_str(json).unwrap();
        assert_eq!(
            response
                .message
                .decode()
                .unwrap()
                .unwrap()
                .content
                .as_deref(),
            Some("Hello from Ollama")
        );
        assert_eq!(response.prompt_eval_count, Some(25));
        assert_eq!(response.eval_count, Some(40));
    }

    #[test]
    fn response_deserializes_without_token_counts() {
        let json = r#"{"message": {"content": "Hi"}}"#;
        let response: OllamaChatResponse = serde_json::from_str(json).unwrap();
        assert_eq!(
            response
                .message
                .decode()
                .unwrap()
                .unwrap()
                .content
                .as_deref(),
            Some("Hi")
        );
        assert!(response.prompt_eval_count.is_none());
        assert!(response.eval_count.is_none());
    }

    #[test]
    fn build_options_none_when_no_temperature() {
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "llama3".into(),
            messages: vec![ChatMessage::user("hi")],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        assert!(OllamaProvider::build_options(&request).is_none());
    }

    #[test]
    fn build_options_some_when_temperature_set() {
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "llama3".into(),
            messages: vec![ChatMessage::user("hi")],
            temperature: Some(0.5),
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };
        let options = OllamaProvider::build_options(&request).unwrap();
        assert_eq!(options.temperature, Some(0.5));
    }

    #[test]
    fn default_endpoint_and_capabilities() {
        let provider = OllamaProvider::new();
        assert_eq!(provider.chat_url(), "http://localhost:11434/api/chat");
        let caps = provider.capabilities();
        assert!(caps.streaming);
        assert!(caps.vision);
    }
}

#[cfg(test)]
mod discovery_input_tests {
    use super::*;

    #[test]
    fn show_metadata_preserves_thinking_and_input_capabilities_together() {
        let mut request = crate::generation::test_request("instance-model");
        request.reasoning = Some(crate::types::ReasoningConfig::Disabled);
        for capabilities in [
            None,
            Some(vec!["completion"]),
            Some(vec!["completion", "vision"]),
        ] {
            for thinking in [None, Some(serde_json::json!({"values": [true, false]}))] {
                let mut body = serde_json::json!({});
                if let Some(capabilities) = &capabilities {
                    body["capabilities"] = serde_json::json!(capabilities);
                }
                if let Some(thinking) = &thinking {
                    body["thinking"] = thinking.clone();
                }
                let show: OllamaShowResponse = serde_json::from_value(body).unwrap();
                let selected = OllamaProvider::resolve_think(&request, show.thinking.as_ref());
                if thinking.is_some() {
                    assert_eq!(selected.unwrap(), Some(serde_json::json!(false)));
                } else {
                    assert!(selected.is_err());
                }
                let mut model: ProviderModelInfo = serde_json::from_value(serde_json::json!({
                    "id": "instance-model", "provider": "ollama", "limits": {}, "capabilities": {}
                }))
                .unwrap();
                apply_show_input(&mut model, show);
                let vision = capabilities
                    .as_ref()
                    .map(|values| values.contains(&"vision"));
                assert_eq!(model.capabilities.vision, vision);
                assert_eq!(
                    model.capabilities.input_modalities,
                    vision.map(|vision| {
                        if vision {
                            vec!["text".into(), "image".into()]
                        } else {
                            vec!["text".into()]
                        }
                    })
                );
            }
        }
    }

    #[test]
    fn show_missing_is_unknown_and_explicit_capabilities_are_instance_input_evidence() {
        let mut model:ProviderModelInfo=serde_json::from_value(serde_json::json!({"id":"instance-model","provider":"ollama","limits":{},"capabilities":{}})).unwrap();
        apply_show_input(
            &mut model,
            serde_json::from_value(serde_json::json!({})).unwrap(),
        );
        assert_eq!(model.capabilities.vision, None);
        apply_show_input(
            &mut model,
            serde_json::from_value(serde_json::json!({"capabilities":["completion","vision"]}))
                .unwrap(),
        );
        assert_eq!(
            model.capabilities.input_modalities,
            Some(vec!["text".into(), "image".into()])
        );
        apply_show_input(
            &mut model,
            serde_json::from_value(serde_json::json!({"capabilities":["completion"]})).unwrap(),
        );
        assert_eq!(model.capabilities.vision, Some(false));
    }
}

#[cfg(test)]
#[path = "wire_tests/ollama.rs"]
mod wire_contract_tests;

#[cfg(test)]
mod html_preview_contract_tests {
    use super::*;
    use crate::ChatMessage;
    use crate::attachments::prepare_messages_for_provider_async;
    use crate::attachments::regression::{html_preview_fixture, scoped};
    use crate::traits::Provider;
    #[tokio::test]
    async fn html_preview_parallel_results_budget_wire_and_replay() {
        let provider = OllamaProvider::new();
        let (state, canonical) = html_preview_fixture("ollama", "ollama-chat");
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
                serde_json::to_value(OllamaProvider::convert_messages(&prepared).unwrap()).unwrap();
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
            assert_eq!(wire[3]["images"].as_array().unwrap().len(), 6);
            let caption = wire[3]["content"].as_str().unwrap();
            for appearance in ["light", "dark"] {
                for width in [360, 768, 1024] {
                    assert!(caption.contains(&format!("{appearance}, {width} CSS px")));
                }
            }
        }
        assert_eq!(serde_json::to_value(&canonical.messages).unwrap(), before);
        let (unsupported, request) = html_preview_fixture("ollama", "unsupported-endpoint");
        assert!(
            scoped(unsupported, provider.prepare_input_budget(request))
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod cache_usage_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn native_cached_prompt_subset_survives_json_and_stream_without_inventing_old_server_counts()
     {
        for cached in [None, Some(0_u64), Some(80)] {
            let mut body = json!({"message":{"role":"assistant","content":"done"},"done":true,"done_reason":"stop","prompt_eval_count":100,"eval_count":5});
            if let Some(cached) = cached {
                body["prompt_eval_cached_count"] = json!(cached);
            }
            let response = OllamaProvider::decode_chat_fixture(body.clone()).unwrap();
            let usage = response.usage.unwrap();
            assert_eq!(usage.input_tokens, Some(100));
            assert_eq!(usage.cache_read_input_tokens, cached);
            assert_eq!(usage.uncached_input_tokens, cached.map(|read| 100 - read));
            let bytes = bytes::Bytes::from(format!("{body}\n"));
            let stream = futures_util::stream::iter(vec![Ok(bytes)]).boxed();
            let chunks = OllamaProvider::decode_stream(stream)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert_eq!(chunks.last().unwrap().usage, Some(usage));
        }
    }
}
