//! API provider transport boundary.
//!
//! This crate models model providers exposed through the provider registry.
//! Local CLI-backed agent runtimes such as Codex or Claude CLI belong in
//! `pioneer-cli-agent-runtime` and must not be implemented as `Provider`
//! adapters.

pub mod attachments;
pub mod catalog;
pub mod continuation;
pub mod decision;
pub use decision::{DecisionRequest, DecisionResponse};
pub mod definition;
pub mod factory;
pub mod failure;
pub mod file_tools;
mod generation;
pub mod history;
mod http;
mod operation;
pub use operation::{GenerationResult, ProviderOperationHandle};
pub mod image_generation;
mod media;
pub use image_generation::{ImageGenerationRequest, ImageGenerationResponse};
mod speech_generation;
pub use speech_generation::{SpeechGenerationRequest, SpeechGenerationResponse};
mod video_generation;
pub use video_generation::{VideoGenerationRequest, VideoGenerationResponse};
pub mod messages;
pub mod prompt_cache;
mod service_mode;
pub use messages::{
    ProviderMessage, ProviderMessageBoundary, ProviderMessageCollector, ProviderMessageId,
    ProviderMessageMetadata, ProviderRoundUiCopy, ProviderRoundUiCopyKind,
};
pub mod providers;
pub mod registry;
pub mod selection;
pub mod tool_declarations;
pub mod tools;
pub mod traits;
pub mod types;
pub mod usage;

pub use attachments::{
    ArtifactExternalRefCacheBackend, ArtifactExternalRefCachePolicy,
    ArtifactExternalRefLookupRequest, ArtifactExternalRefStoreRequest, AttachmentBudgetReport,
    AttachmentCircuitBreakerPolicy, AttachmentNormalizationPolicy, AttachmentPipelineConfig,
    AttachmentRetryPolicy, AttachmentRuntimePolicy, AttachmentSecurityPolicy,
    AttachmentTransportKind, AttachmentTransportPlan, PreparedAttachment, PreparedAttachmentSource,
    PreparedProviderMessages, default_attachment_pipeline_config, infer_mime_from_reference,
    lookup_uploaded_reference_with_artifact_for_authority, set_artifact_external_ref_cache_backend,
    set_default_attachment_pipeline_config, store_uploaded_reference_for_authority,
    upload_registry_key_for_authority,
};
pub use definition::{
    ProviderEndpointDefinition, provider_definition, provider_definitions, provider_is_available,
    validate_provider_base_url,
};
pub use factory::create_provider;
pub use file_tools::{
    NATIVE_FILE_TOOL_SCHEMA_VERSION, NativeFileToolCapability, NativePatchPayload,
    NativePatchWireShape, apply_patch_tool_schema, read_file_tool_schema,
    select_native_file_tool_capability,
};
pub use http::validate_proxy_url;
pub use registry::{
    ProviderAuthorityFingerprint, ProviderAuthorityRevoked, ProviderRegistry,
    ProviderRegistryCapacityExceeded, ProviderRegistryDefinitionCapacityExceeded,
    ProviderRegistryLimits, ProviderRegistryStats,
};
pub use traits::{Provider, ProviderWarmupOutcome};
pub use types::{
    AttachmentArtifactContext, AttachmentDataSource, CanonicalProviderRoundEnvelope, ChatMessage,
    ChatRequest, ChatResponse, CompiledPromptPayload, EmbeddingRequest, EmbeddingResponse,
    InputContentType, InputTypeSupport, MessageAttachment, MessageContentPart, MessageProvenance,
    MessageSourceAlias, MessageSourceIdentity, MessageSourceRef, ModelInputItem,
    ProviderCallIdentity, ProviderCapabilities, ProviderFailureClassification,
    ProviderHttpErrorBodyTooLarge, ProviderInputCapabilities, ProviderMessageDelivery,
    ProviderReplayState, ProviderResponseLimits, ProviderResponseTooLarge, ProviderStream,
    ProviderStreamDiagnostics, ProviderTermination, ProviderTimeoutPolicy, ProviderToolCall,
    ProviderUsageProfile, ReasoningConfig, ReasoningEffort, Role, StreamChunk, TokenUsage,
    ToolChoice, ToolDefinition,
};
