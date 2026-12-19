use crate::file_tools::NativeFileToolCapability;
use crate::types::{
    ChatRequest, ChatResponse, EmbeddingRequest, EmbeddingResponse, ProviderCapabilities,
    ProviderFailureClassification, StreamChunk,
};
use anyhow::Result;
use async_trait::async_trait;
use futures_util::stream::BoxStream;

use pioneer_protocol::ProviderModelInfo;

/// Result of a safe, non-inference provider warm-up.
///
/// `NotSupported` is intentionally distinct from success: adapters that do
/// not expose a harmless health/authentication endpoint must not be reported
/// as verified merely because the default implementation did no work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderWarmupOutcome {
    Completed,
    NotSupported,
}

#[async_trait]
pub trait Provider: Send + Sync {
    /// Human-readable provider name (e.g. "openrouter", "anthropic").
    fn name(&self) -> &str;

    /// Actual adapter API, independent of the API preferred by the model catalog.
    fn usage_api(&self) -> &'static str {
        "chat_completions"
    }

    fn usage_api_version(&self) -> Option<String> {
        None
    }

    /// Public route identity: an opaque endpoint fingerprint and API template.
    /// Never credentials, query, private host or configured path fragments.
    fn usage_route(&self) -> Option<String> {
        None
    }

    /// Immutable per-request route evidence, captured before physical dispatch.
    fn request_usage_profile(&self, _request: &ChatRequest) -> Result<crate::ProviderUsageProfile> {
        Ok(crate::ProviderUsageProfile {
            api: self.usage_api().into(),
            api_version: self.usage_api_version(),
            route: self.usage_route(),
        })
    }

    /// Non-secret identity of the credential/account/endpoint authority that
    /// created this instance. Registry-managed providers always expose one;
    /// directly constructed test providers may remain unbound.
    fn authority_fingerprint(&self) -> Option<&str> {
        None
    }

    /// Declares what features this provider supports.
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities::default()
    }

    /// Prepare connection-owned model facts before selecting tools or admitting input.
    /// The default does no work; providers with lazy discovery own its caching.
    /// Callers must keep this future within their cancellation/deadline scope.
    async fn prepare_model(&self, _model: &str) -> Result<()> {
        Ok(())
    }

    /// Budget facts for the selected connection, including discovered private
    /// models. Public providers retain the existing catalog resolution.
    async fn model_limits(&self, model: &str) -> Result<crate::catalog::CatalogLimits> {
        Ok(crate::catalog::model_catalog()?.limits(self.name(), model))
    }

    /// Exact embeddings adapter route; absence never inherits a chat endpoint.
    fn embedding_usage_profile(&self) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "embeddings".into(),
            api_version: None,
            route: None,
        }
    }

    /// Context pricing metadata for the selected authority; never technical limits.
    async fn model_context_tiers(
        &self,
        model: &str,
    ) -> Result<Option<pioneer_protocol::ProviderContextTiers>> {
        if let Some(entry) = self.model_catalog_entry(model) {
            return Ok(Some(crate::catalog::context_tiers_for_model(&entry)));
        }
        Ok(crate::catalog::model_catalog()?
            .context_tiers(self.name(), model)
            .cloned())
    }

    /// Normalized source facts. Registry wrappers enforce endpoint authority.
    async fn model_service_modes(
        &self,
        model: &str,
    ) -> Result<Option<pioneer_protocol::SourceServiceModes>> {
        Ok(crate::catalog::model_catalog()?
            .source_service_modes(self.name(), model)
            .cloned())
    }

    /// Explicit authority-local service metadata supplied by a recording fixture.
    #[cfg(feature = "test-support")]
    fn fixture_service_modes(&self, _model: &str) -> Option<pioneer_protocol::SourceServiceModes> {
        None
    }

    /// Neutral mapping is authority-owned; arbitrary compatible endpoints omit it.
    fn standard_service_mode(&self, _model: &str) -> pioneer_protocol::ServiceModeParameters {
        pioneer_protocol::ServiceModeParameters::Neutral
    }

    /// Optional authority-owned model facts, including usage accounting evidence.
    /// When present, the owning provider also decides `model_tool_calling`;
    /// wrappers must not substitute public facts for that model decision.
    /// These facts must never be published into the process-wide public catalog.
    fn model_catalog_entry(&self, _model: &str) -> Option<crate::catalog::CatalogModel> {
        None
    }

    /// Adapter capability is a protocol ceiling; known catalog model support
    /// can narrow it. Absence remains unknown, not evidence for every model.
    fn model_tool_calling(&self, model: &str) -> bool {
        self.capabilities().tool_calling
            && crate::tools::policy::model_tool_support(self.name(), model) != Some(false)
    }

    /// Whether this endpoint can retain tool definitions with an explicit
    /// prohibition on new calls. Compatible transports opt in per endpoint.
    fn keeps_tools_when_disabled(&self, _model: &str) -> bool {
        false
    }

    /// Selects the native file-tool wire contract for this provider/model.
    /// The decision is provider-owned and fail-closed for unknown families;
    /// callers must use the same result for both catalog and prompt output.
    fn native_file_tool_capability(&self, model: &str) -> NativeFileToolCapability {
        crate::file_tools::select_native_file_tool_capability(self.name(), model)
    }

    /// Classify a provider-owned error when the adapter has structured
    /// knowledge that the provider-neutral fallback cannot have.
    ///
    /// Returning `None` is always safe: unknown request rejections are not
    /// retried, while transport/HTTP transient failures are classified by the
    /// shared provider-neutral fallback before endpoint errors are redacted.
    fn classify_failure(&self, error: &anyhow::Error) -> Option<ProviderFailureClassification> {
        crate::failure::classify_stream_error(error)
            .or_else(|| crate::failure::classify_http_error(error))
    }

    /// Materialize and locally budget the media that this request will send.
    /// The registry wrapper supplies and revalidates the same authority as chat.
    /// This path performs no model request or provider upload.
    async fn prepare_input_budget(
        &self,
        request: ChatRequest,
    ) -> Result<crate::attachments::PreparedInputBudget> {
        let request = crate::history::project_request_for_provider(self.name(), request)?;
        crate::attachments::input_estimate::prepare(self.name(), &self.capabilities(), request)
            .await
    }

    /// Whether this adapter can repeat the same model request without streaming.
    /// The caller still owns replay safety and the retry budget.
    fn supports_non_stream_recovery(&self) -> bool {
        false
    }

    /// Send a chat request and receive the complete response.
    async fn chat(&self, request: ChatRequest) -> Result<ChatResponse>;

    /// Send a chat request and receive a stream of response chunks.
    ///
    /// Chunks may contain text deltas, reasoning deltas, and/or tool calls.
    /// The stream ends with a chunk where `is_final == true`.
    /// Providers that don't support streaming should fall back to calling
    /// `chat()` and returning the full response as a single chunk.
    async fn stream_chat(
        &self,
        request: ChatRequest,
    ) -> Result<BoxStream<'static, Result<StreamChunk>>>;

    /// Send a stream with request-owned facts for agent-side deadline failures.
    /// Default adapters retain their existing stream behavior with no known ID.
    async fn stream_chat_with_diagnostics(
        &self,
        request: ChatRequest,
    ) -> Result<crate::ProviderStream> {
        self.stream_chat(request)
            .await
            .map(crate::ProviderStream::new)
    }

    /// List all models available from this provider.
    /// Default implementation returns an error for providers that don't support listing.
    async fn list_models(&self) -> Result<Vec<ProviderModelInfo>> {
        anyhow::bail!("provider '{}' does not support listing models", self.name())
    }

    /// A shared model ID can have a separate price on the Decision API.
    fn decision_tariff(&self, _model: &str) -> Option<crate::catalog::CatalogModel> {
        None
    }

    fn decision_inventory(&self) -> Option<crate::decision::Inventory> {
        None
    }

    async fn native_decision_models(
        &self,
        available: &[ProviderModelInfo],
    ) -> Result<Vec<ProviderModelInfo>> {
        Ok(crate::decision::confirmed(available))
    }

    fn decision_endpoint(
        &self,
        _protocol: Option<crate::decision::Wire>,
    ) -> Result<crate::decision::Endpoint> {
        anyhow::bail!("decision_unsupported")
    }

    async fn list_decision_models(&self) -> Result<Vec<ProviderModelInfo>> {
        let public = crate::decision::uses_public_catalog(self);
        crate::decision::catalog(self, public).await
    }

    fn decision_usage_profile(
        &self,
        request: &crate::DecisionRequest,
    ) -> Result<crate::ProviderUsageProfile> {
        if let Some(wire) = request.native {
            crate::decision::answer_schema(&request.questions)?;
            return Ok(self.decision_endpoint(Some(wire))?.pinned(wire)?.profile());
        }
        self.request_usage_profile(&request.chat_request()?)
    }

    async fn decide(&self, request: crate::DecisionRequest) -> Result<crate::DecisionResponse> {
        anyhow::ensure!(self.capabilities().decision, "decision_unsupported");
        if let Some(wire) = request.native {
            return self
                .decision_endpoint(Some(wire))?
                .pinned(wire)?
                .send(self.name(), request)
                .await;
        }
        crate::decision::structured_call(self, request, crate::decision::uses_public_catalog(self))
            .await
    }

    /// List embedding models available from this provider.
    /// Default implementation returns an error for providers that don't support embeddings.
    async fn list_embedding_models(&self) -> Result<Vec<ProviderModelInfo>> {
        anyhow::bail!(
            "provider '{}' does not support listing embedding models",
            self.name()
        )
    }

    /// List transcription models available from this provider.
    /// Default implementation returns an error for providers that don't support transcription.
    async fn list_transcription_models(&self) -> Result<Vec<ProviderModelInfo>> {
        anyhow::bail!(
            "provider '{}' does not support listing transcription models",
            self.name()
        )
    }

    /// Adapter transport capability. A specific model still needs positive
    /// generation evidence from scoped discovery or the catalog.
    fn supports_image_generation(&self) -> bool {
        false
    }

    async fn list_image_models(&self) -> Result<Vec<ProviderModelInfo>> {
        if !self.supports_image_generation() {
            return Ok(Vec::new());
        }
        self.list_models().await
    }

    fn image_usage_profile(&self, _image_count: usize) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "image_generation".into(),
            api_version: None,
            route: None,
        }
    }

    async fn generate_image(
        &self,
        _request: crate::ImageGenerationRequest,
    ) -> Result<crate::GenerationResult<crate::ImageGenerationResponse>> {
        anyhow::bail!("This provider does not offer image generation")
    }

    /// Only adapters that can return Pending need to implement this.
    async fn poll_image_generation(
        &self,
        _operation: &crate::ProviderOperationHandle,
    ) -> Result<crate::GenerationResult<crate::ImageGenerationResponse>> {
        anyhow::bail!("This provider does not support polling image generation")
    }

    fn supports_speech_generation(&self) -> bool {
        false
    }
    async fn list_speech_models(&self) -> Result<Vec<ProviderModelInfo>> {
        Ok(Vec::new())
    }
    fn speech_usage_profile(&self) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "speech_generation".into(),
            api_version: None,
            route: None,
        }
    }
    async fn generate_speech(
        &self,
        _request: crate::SpeechGenerationRequest,
    ) -> Result<crate::SpeechGenerationResponse> {
        anyhow::bail!("This provider does not offer speech generation")
    }

    fn supports_video_generation(&self) -> bool {
        false
    }

    async fn list_video_models(&self) -> Result<Vec<ProviderModelInfo>> {
        if !self.supports_video_generation() {
            return Ok(Vec::new());
        }
        self.list_models().await
    }

    fn video_usage_profile(&self, _image_count: usize) -> crate::ProviderUsageProfile {
        crate::ProviderUsageProfile {
            api: "video_generation".into(),
            api_version: None,
            route: None,
        }
    }

    async fn generate_video(
        &self,
        _request: crate::VideoGenerationRequest,
    ) -> Result<crate::GenerationResult<crate::VideoGenerationResponse>> {
        anyhow::bail!("This provider does not offer video generation")
    }

    /// Only adapters that can return Pending need to implement this.
    async fn poll_video_generation(
        &self,
        _operation: &crate::ProviderOperationHandle,
    ) -> Result<crate::GenerationResult<crate::VideoGenerationResponse>> {
        anyhow::bail!("This provider does not support polling video generation")
    }

    /// False means the adapter does not support remote cancellation.
    async fn cancel_generation(&self, _operation: &crate::ProviderOperationHandle) -> Result<bool> {
        Ok(false)
    }

    /// Purpose-filtered picker list. Raw discovery methods retain their existing
    /// execution/catalog semantics. Registry wrappers add only scoped fallback.
    async fn list_models_for_selection(
        &self,
        purpose: crate::selection::ModelPurpose,
    ) -> Result<Vec<ProviderModelInfo>> {
        use crate::selection::ModelPurpose;
        let models = match purpose {
            ModelPurpose::Chat => self.list_models().await?,
            ModelPurpose::Image if !self.supports_image_generation() => return Ok(Vec::new()),
            ModelPurpose::Image => self.list_image_models().await?,
            ModelPurpose::Speech if !self.supports_speech_generation() => return Ok(Vec::new()),
            ModelPurpose::Speech => self.list_speech_models().await?,
            ModelPurpose::Video if !self.supports_video_generation() => return Ok(Vec::new()),
            ModelPurpose::Video => self.list_video_models().await?,
            ModelPurpose::Embeddings => self.list_embedding_models().await?,
            ModelPurpose::Decision => self.list_decision_models().await?,
            ModelPurpose::Transcription => self.list_transcription_models().await?,
        };
        Ok(crate::selection::filter_models(
            self.name(),
            self.usage_api(),
            &self.capabilities(),
            purpose,
            models,
            None,
        ))
    }

    /// Create embeddings for one or more input texts.
    /// Default implementation returns an error for providers that do not support embeddings.
    async fn embed(&self, _request: EmbeddingRequest) -> Result<EmbeddingResponse> {
        anyhow::bail!("provider '{}' does not support embeddings", self.name())
    }

    /// Run a safe readiness probe without making a paid inference request.
    ///
    /// Adapters without a harmless health/authentication endpoint return
    /// `NotSupported`; callers must preserve that distinction instead of
    /// treating a no-op as proof of readiness.
    async fn warmup(&self) -> Result<ProviderWarmupOutcome> {
        Ok(ProviderWarmupOutcome::NotSupported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        ChatMessage, ChatResponse, ProviderCapabilities, ProviderInputCapabilities, StreamChunk,
        TokenUsage,
    };
    use futures_util::{StreamExt, stream};

    struct MockProvider;

    #[async_trait]
    impl Provider for MockProvider {
        fn name(&self) -> &str {
            "mock"
        }

        fn capabilities(&self) -> ProviderCapabilities {
            ProviderCapabilities {
                streaming: true,
                vision: false,
                tool_calling: false,
                decision: false,
                embeddings: false,
                transcription: false,
                input_types: ProviderInputCapabilities::fallback_for_all_file_types(),
            }
        }

        async fn chat(&self, _request: ChatRequest) -> Result<ChatResponse> {
            Ok(ChatResponse {
                messages: Vec::new(),
                text: "mock response".into(),
                usage: Some(TokenUsage {
                    input_tokens: Some(10),
                    output_tokens: Some(5),
                    ..Default::default()
                }),
                reasoning_content: None,
                tool_calls: Vec::new(),
                provider_replay_state: None,
                termination: crate::ProviderTermination::Complete,
            })
        }

        async fn stream_chat(
            &self,
            _request: ChatRequest,
        ) -> Result<BoxStream<'static, Result<StreamChunk>>> {
            let chunks = vec![
                Ok(StreamChunk::delta("hello ")),
                Ok(StreamChunk::delta("world")),
                Ok(StreamChunk::final_chunk_with(
                    crate::ProviderTermination::Complete,
                )),
            ];
            Ok(stream::iter(chunks).boxed())
        }
    }

    #[test]
    fn provider_failure_classification_is_optional_and_conservative() {
        let provider = MockProvider;
        let error = anyhow::anyhow!("opaque provider rejection");
        assert!(provider.classify_failure(&error).is_none());
    }

    #[tokio::test]
    async fn mock_provider_chat() {
        let provider = MockProvider;
        // Default preparation must not require a catalog entry or discovery.
        provider.prepare_model("test-model").await.unwrap();
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "test-model".into(),
            messages: vec![ChatMessage::user("hello")],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };

        let response = provider.chat(request).await.unwrap();
        assert_eq!(response.text, "mock response");
        assert_eq!(response.usage.as_ref().unwrap().input_tokens, Some(10));
    }

    #[tokio::test]
    async fn provider_defaults_to_unsupported_transcription_listing() {
        let error = MockProvider
            .list_transcription_models()
            .await
            .expect_err("mock provider should not list transcription models");

        assert_eq!(
            error.to_string(),
            "provider 'mock' does not support listing transcription models"
        );
    }

    #[tokio::test]
    async fn provider_default_warmup_is_explicitly_unverified() {
        assert_eq!(
            MockProvider.warmup().await.expect("default warm-up"),
            ProviderWarmupOutcome::NotSupported
        );
    }

    #[tokio::test]
    async fn default_budget_preflight_uses_target_model_history_projection() {
        use crate::{MessageProvenance, MessageSourceRef, ProviderReplayState};

        let replay = ProviderReplayState::for_model(
            "foreign",
            "source-model",
            serde_json::json!({
                "schema_version":1,
                "assistant_message":{
                    "content":null,
                    "reasoning_content":"meaningful reasoning",
                    "tool_calls":[]
                }
            }),
        );
        let mut message = ChatMessage::assistant("answer");
        message.provider_replay_state = Some(replay.clone());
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
        let request = ChatRequest {
            tool_declarations: None,
            service_mode: None,
            model: "target-model".into(),
            messages: vec![message.clone()],
            temperature: None,
            max_tokens: None,
            tools: None,
            tool_choice: None,
            parallel_tool_calls: None,
            reasoning: None,
            compiled_prompt: None,
        };

        let prepared = MockProvider.prepare_input_budget(request).await.unwrap();
        assert_eq!(
            prepared.request.messages[0].reasoning_content.as_deref(),
            Some("meaningful reasoning")
        );
        assert!(prepared.request.messages[0].provider_replay_state.is_none());
        assert_eq!(message.provider_replay_state.as_ref(), Some(&replay));
    }
}
