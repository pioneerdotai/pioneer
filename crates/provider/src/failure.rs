//! Provider-neutral failure classification shared by transport redaction and agent fallback.
//! Raw adapter text is classified before it is discarded by the endpoint boundary.

use crate::types::ProviderFailureClassification;
use pioneer_protocol::{ProviderFailureClass, ProviderFailureStage};

/// Confirmed interruption or missing completion of a provider stream.
/// This contains no response, endpoint or provider-controlled detail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderStreamIncomplete {
    BodyInterrupted,
    EofWithoutTerminalMarker,
    DoneWithoutFinishReason,
}

impl std::fmt::Display for ProviderStreamIncomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::BodyInterrupted => "provider stream body was interrupted",
            Self::EofWithoutTerminalMarker => "provider stream ended before a terminal marker",
            Self::DoneWithoutFinishReason => "provider stream ended without a finish_reason",
        })
    }
}

impl std::error::Error for ProviderStreamIncomplete {}

/// A native error outcome with an allowlisted cause. Provider-controlled error
/// messages and unknown codes are deliberately discarded at the decode boundary.
/// Display/Debug and downstream diagnostics can never expose response payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnthropicStreamError {
    Overloaded,
    RateLimit,
    Authentication,
    Permission,
    InvalidRequest,
    NotFound,
    Api,
    Unknown,
}

impl AnthropicStreamError {
    pub fn from_type(error_type: Option<&str>) -> Self {
        match error_type {
            Some("overloaded_error") => Self::Overloaded,
            Some("rate_limit_error") => Self::RateLimit,
            Some("authentication_error") => Self::Authentication,
            Some("permission_error") => Self::Permission,
            Some("invalid_request_error") => Self::InvalidRequest,
            Some("not_found_error") => Self::NotFound,
            Some("api_error") => Self::Api,
            _ => Self::Unknown,
        }
    }

    pub fn code(self) -> &'static str {
        match self {
            Self::Overloaded => "overloaded_error",
            Self::RateLimit => "rate_limit_error",
            Self::Authentication => "authentication_error",
            Self::Permission => "permission_error",
            Self::InvalidRequest => "invalid_request_error",
            Self::NotFound => "not_found_error",
            Self::Api => "api_error",
            Self::Unknown => "unknown_native_error",
        }
    }

    fn classification(self) -> ProviderFailureClassification {
        let class = match self {
            Self::Overloaded | Self::Api => ProviderFailureClass::Provider5xx,
            Self::RateLimit => ProviderFailureClass::RateLimit,
            Self::Authentication | Self::Permission => ProviderFailureClass::AuthOrPermission,
            Self::InvalidRequest | Self::NotFound | Self::Unknown => {
                ProviderFailureClass::ProviderRejected
            }
        };
        let mut classification = ProviderFailureClassification::new(class);
        classification.provider_code = (self != Self::Unknown).then(|| self.code().to_owned());
        // Native events have no HTTP failure status: the response was HTTP 200.
        classification
    }
}

impl std::fmt::Display for AnthropicStreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Anthropic stream failed ({})", self.code())
    }
}

impl std::error::Error for AnthropicStreamError {}

pub fn anthropic_stream_error(error: &anyhow::Error) -> Option<AnthropicStreamError> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<AnthropicStreamError>().copied())
}

pub fn classify_stream_error(error: &anyhow::Error) -> Option<ProviderFailureClassification> {
    if let Some(native) = anthropic_stream_error(error) {
        return Some(native.classification());
    }
    if let Some(native) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<ClassifiedNativeChatError>())
    {
        return Some(ProviderFailureClassification::new(native.class));
    }
    if let Some(native) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<NativeResponseStatusError>())
    {
        return Some(ProviderFailureClassification::new(match native.status {
            Some(429) => ProviderFailureClass::RateLimit,
            Some(401 | 403) => ProviderFailureClass::AuthOrPermission,
            Some(500..=599) => ProviderFailureClass::Provider5xx,
            _ => ProviderFailureClass::ProviderRejected,
        }));
    }
    if provider_stream_incomplete(error).is_some() {
        return Some(ProviderFailureClassification::new(
            ProviderFailureClass::StreamTruncated,
        ));
    }
    error
        .downcast_ref::<ResponseProtocolError>()
        .map(|_| ProviderFailureClassification::new(ProviderFailureClass::ResponseProtocol))
}

/// Carries a local diagnostic without retaining arbitrary wire content.
#[derive(Debug)]
pub(crate) struct ResponseProtocolError(pub(crate) &'static str);

impl std::fmt::Display for ResponseProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ResponseProtocolError {}

pub(crate) fn require_error_payload(is_error: bool, has_error: bool) -> anyhow::Result<()> {
    if is_error && !has_error {
        return Err(
            ResponseProtocolError("provider error event is missing its error payload").into(),
        );
    }
    Ok(())
}

#[derive(Debug, serde::Deserialize)]
pub(crate) struct NativeChatError {
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    code: Option<Box<serde_json::value::RawValue>>,
    #[serde(default, rename = "type")]
    error_type: Option<String>,
}

impl NativeChatError {
    pub(crate) fn into_error(self) -> anyhow::Error {
        // Codes are scalar hints. A nonstandard object or array should
        // neither expand into a JSON tree nor supply classification text.
        let code = self.code.as_deref().and_then(|code| {
            let code = code.get();
            if code.starts_with('"') {
                serde_json::from_str::<String>(code).ok()
            } else if code.starts_with(|c: char| c.is_ascii_digit() || c == '-') {
                Some(code.to_owned())
            } else {
                None
            }
        });
        let native_status = code.as_deref().and_then(|code| code.parse().ok());
        let mut parts = Vec::new();
        if let Some(message) = self.message.filter(|message| !message.trim().is_empty()) {
            parts.push(message);
        }
        if let Some(error_type) = self
            .error_type
            .filter(|error_type| !error_type.trim().is_empty())
        {
            parts.push(format!("type={error_type}"));
        }
        if let Some(code) = code.filter(|code| !code.trim().is_empty()) {
            parts.push(format!("code={code}"));
        }
        match require_error_payload(true, !parts.is_empty()) {
            Ok(()) => native_chat_error(&parts.join(", "), native_status),
            Err(error) => error,
        }
    }
}

pub(crate) fn require_buffered_chat_error_payload(
    event_type: Option<&str>,
    object: Option<&str>,
    has_error: bool,
) -> anyhow::Result<()> {
    require_error_payload(
        event_type == Some("error") || object == Some("error"),
        has_error,
    )
}

pub(crate) fn buffered_chat_choices<T: serde::de::DeserializeOwned>(
    event_type: Option<&str>,
    object: Option<&str>,
    error: Option<NativeChatError>,
    choices: crate::tools::parse::DeferredResponseField<Option<Vec<T>>>,
) -> anyhow::Result<Vec<T>> {
    require_buffered_chat_error_payload(event_type, object, error.is_some())?;
    if let Some(error) = error {
        return Err(error.into_error());
    }
    choices
        .decode()?
        .ok_or_else(|| ResponseProtocolError("Chat Completions response is missing choices").into())
}

/// Classify native Chat error details once, then discard all provider-controlled
/// text. Numeric event codes are classification hints, never HTTP status metadata.
fn native_chat_error(detail: &str, native_status: Option<u16>) -> anyhow::Error {
    let class = classify_provider_failure_class(
        &detail.to_ascii_lowercase(),
        ProviderFailureStage::Connect,
        native_status.filter(|status| (100..600).contains(status)),
        None,
    );
    ClassifiedNativeChatError {
        class: if class == ProviderFailureClass::Unknown {
            ProviderFailureClass::ProviderRejected
        } else {
            class
        },
    }
    .into()
}

#[derive(Debug)]
struct ClassifiedNativeChatError {
    class: ProviderFailureClass,
}
impl std::fmt::Display for ClassifiedNativeChatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Chat Completions request failed ({:?})", self.class)
    }
}
impl std::error::Error for ClassifiedNativeChatError {}

/// Numeric native status, without raw provider text or payloads. This is an
/// native outcome, not the status of the already accepted HTTP response.
#[derive(Debug)]
pub(crate) struct NativeResponseStatusError {
    protocol: &'static str,
    status: Option<u16>,
}

impl NativeResponseStatusError {
    pub(crate) fn new(protocol: &'static str, status: Option<u16>) -> Self {
        Self {
            protocol,
            status: status.filter(|status| (100..600).contains(status)),
        }
    }
}

impl std::fmt::Display for NativeResponseStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} response failed", self.protocol)?;
        if let Some(status) = self.status {
            write!(f, " (native status {status})")?;
        }
        Ok(())
    }
}

impl std::error::Error for NativeResponseStatusError {}

/// Endpoint redaction retains only this safe typed source, never the raw error.
pub fn provider_stream_incomplete(error: &anyhow::Error) -> Option<ProviderStreamIncomplete> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<ProviderStreamIncomplete>().copied())
}

/// Internal carrier for HTTP response facts across fallible body diagnostics.
/// The original diagnostic remains in the chain until endpoint redaction drops it.
#[derive(Debug)]
pub(crate) struct ProviderHttpFailure {
    pub(crate) classification: ProviderFailureClassification,
    pub(crate) source: anyhow::Error,
}

impl std::fmt::Display for ProviderHttpFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.source, f)
    }
}

impl std::error::Error for ProviderHttpFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub(crate) fn classify_http_error(error: &anyhow::Error) -> Option<ProviderFailureClassification> {
    if let Some(failure) = error.downcast_ref::<ProviderHttpFailure>() {
        return Some(failure.classification.clone());
    }
    if let Some(oversized) = error.downcast_ref::<crate::types::ProviderHttpErrorBodyTooLarge>() {
        return Some(classify_http_error_body_too_large(oversized.status));
    }
    let request = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<reqwest::Error>())?;
    let status = request.status().map(|status| status.as_u16())?;
    let class =
        classify_provider_failure_class("", ProviderFailureStage::Connect, Some(status), None);
    let mut classification = ProviderFailureClassification::new(class);
    classification.http_status = Some(status);
    classification.is_network_error = true;
    Some(classification)
}

/// A bounded error body has no safe provider detail to classify. Preserve the
/// existing status-only fallback used by agent for this typed transport error.
pub fn classify_http_error_body_too_large(status: u16) -> ProviderFailureClassification {
    let class = match status {
        429 => ProviderFailureClass::RateLimit,
        500..=599 => ProviderFailureClass::Provider5xx,
        _ => ProviderFailureClass::ProviderRejected,
    };
    let mut classification = ProviderFailureClassification::new(class);
    classification.http_status = Some(status);
    classification
}

/// Classify already-lowercased adapter text using the established agent fallback.
/// Callers with a typed HTTP status should pass it instead of inferring one
/// from a URL or server-controlled body.
pub fn classify_provider_failure_class(
    message_lower: &str,
    stage: ProviderFailureStage,
    http_status: Option<u16>,
    provider_code: Option<&str>,
) -> ProviderFailureClass {
    if matches!(
        stage,
        ProviderFailureStage::FirstChunk | ProviderFailureStage::MidStream
    ) && message_lower.contains("stream stall")
    {
        return ProviderFailureClass::StreamStall;
    }
    if message_lower.contains("stream truncated") {
        return ProviderFailureClass::StreamTruncated;
    }
    if message_lower.contains("max_output_tokens")
        || message_lower.contains("maximum output tokens")
        || message_lower.contains("output token limit")
    {
        return ProviderFailureClass::MaxOutputTokens;
    }
    if message_lower.contains("prompt too long")
        || message_lower.contains("context length")
        || message_lower.contains("maximum context")
        || message_lower.contains("context too long")
        || message_lower.contains("context window")
        || http_status == Some(413)
    {
        return ProviderFailureClass::ContextTooLarge;
    }
    if http_status == Some(429) || message_lower.contains("rate limit") {
        return ProviderFailureClass::RateLimit;
    }
    if http_status.is_some_and(|status| (500..600).contains(&status)) {
        return ProviderFailureClass::Provider5xx;
    }
    if http_status == Some(401)
        || (http_status == Some(403)
            && (message_lower.contains("token expired")
                || message_lower.contains("token revoked")
                || message_lower.contains("unauthorized")
                || message_lower.contains("authentication")))
        || provider_code
            .map(|value| {
                value.contains("invalid_api_key")
                    || value.contains("auth")
                    || value.contains("token_expired")
            })
            .unwrap_or(false)
    {
        return ProviderFailureClass::AuthExpired;
    }
    if is_image_input_capability_mismatch(message_lower) {
        return ProviderFailureClass::UnsupportedImageInput;
    }
    if is_tool_calling_capability_mismatch(message_lower) {
        return ProviderFailureClass::UnsupportedToolCalling;
    }
    if is_streaming_capability_mismatch(message_lower) {
        return ProviderFailureClass::UnsupportedStreaming;
    }
    if is_unsupported_parameter(message_lower, provider_code) {
        return ProviderFailureClass::UnsupportedParameter;
    }
    if is_generic_capability_mismatch(message_lower) {
        return ProviderFailureClass::UnsupportedCapability;
    }
    if http_status == Some(404)
        || message_lower.contains("model not found")
        || message_lower.contains("unknown model")
        || message_lower.contains("no such model")
    {
        return ProviderFailureClass::ModelNotFound;
    }
    if http_status == Some(403)
        || message_lower.contains("permission denied")
        || message_lower.contains("forbidden")
    {
        return ProviderFailureClass::AuthOrPermission;
    }
    if is_malformed_provider_request(message_lower, provider_code) {
        return ProviderFailureClass::MalformedProviderRequest;
    }
    if http_status == Some(400)
        || message_lower.contains("invalid request")
        || message_lower.contains("bad request")
    {
        return ProviderFailureClass::ProviderRejected;
    }
    if message_lower.contains("error sending request")
        || message_lower.contains("connection")
        || message_lower.contains("dns")
        || message_lower.contains("timed out")
        || message_lower.contains("tunnel error")
        || message_lower.contains("unexpected end of file")
        || message_lower.contains("connection reset")
        || message_lower.contains("broken pipe")
    {
        return ProviderFailureClass::NetworkTransient;
    }
    if matches!(
        stage,
        ProviderFailureStage::FirstChunk | ProviderFailureStage::MidStream
    ) {
        return ProviderFailureClass::StreamStall;
    }
    ProviderFailureClass::Unknown
}

fn is_image_input_capability_mismatch(message_lower: &str) -> bool {
    message_lower.contains("image input")
        && (message_lower.contains("no endpoints found")
            || message_lower.contains("does not support")
            || message_lower.contains("not support")
            || message_lower.contains("unsupported"))
}

fn is_tool_calling_capability_mismatch(message_lower: &str) -> bool {
    (message_lower.contains("tool call")
        || message_lower.contains("tool use")
        || message_lower.contains("function call")
        || message_lower.contains("tools"))
        && (message_lower.contains("does not support")
            || message_lower.contains("not support")
            || message_lower.contains("unsupported")
            || message_lower.contains("no endpoints found"))
}

fn is_streaming_capability_mismatch(message_lower: &str) -> bool {
    // Match the capability itself, not words such as "upstream" or a
    // transport wrapper ("provider stream error: unsupported history").
    [
        "does not support streaming",
        "does not support stream",
        "not support streaming",
        "streaming is not supported",
        "stream is not supported",
        "streaming not supported",
        "stream not supported",
        "unsupported streaming",
        "unsupported stream",
        "streaming unsupported",
        "stream unsupported",
        "streaming disabled",
    ]
    .iter()
    .any(|pattern| message_lower.contains(pattern))
}

fn is_unsupported_parameter(message_lower: &str, provider_code: Option<&str>) -> bool {
    provider_code
        .map(|value| {
            value.contains("unsupported_parameter")
                || value.contains("unknown_parameter")
                || value.contains("unrecognized_parameter")
        })
        .unwrap_or(false)
        || message_lower.contains("unsupported parameter")
        || message_lower.contains("unknown parameter")
        || message_lower.contains("unrecognized parameter")
        || message_lower.contains("unrecognized request argument")
        || message_lower.contains("extra inputs are not permitted")
}

fn is_generic_capability_mismatch(message_lower: &str) -> bool {
    (message_lower.contains("does not support")
        || message_lower.contains("not support")
        || message_lower.contains("unsupported"))
        && (message_lower.contains("capability")
            || message_lower.contains("feature")
            || message_lower.contains("modality")
            || message_lower.contains("endpoint"))
}

fn is_malformed_provider_request(message_lower: &str, provider_code: Option<&str>) -> bool {
    provider_code
        .map(|value| {
            value.contains("invalid_request_error")
                || value.contains("invalid_request")
                || value.contains("bad_request")
        })
        .unwrap_or(false)
        && (message_lower.contains("schema")
            || message_lower.contains("malformed")
            || message_lower.contains("invalid json")
            || message_lower.contains("parse"))
}

/// Extract an untrusted provider code for classification; do not publish it
/// from an endpoint-redacted error without separate sanitization.
pub fn extract_provider_code(message: &str) -> Option<String> {
    let marker = "\"code\":\"";
    let start = message.find(marker)?;
    let rest = &message[start + marker.len()..];
    let end = rest.find('"')?;
    Some(rest[..end].to_owned())
}

#[cfg(test)]
mod replay_classification_tests {
    use super::*;

    #[test]
    fn history_errors_wrapped_by_stream_transport_do_not_disable_streaming() {
        for message in [
            "provider stream error: native replay unsupported: upstream binding authority is unproven",
            "provider stream error: OpenRouter opaque native replay unsupported: upstream prefix/account authority is not exposed by this Chat transport",
            "provider stream error: unsupported history for this endpoint",
        ] {
            assert_ne!(
                classify_provider_failure_class(message, ProviderFailureStage::Connect, None, None),
                ProviderFailureClass::UnsupportedStreaming,
            );
        }
    }

    #[test]
    fn explicit_streaming_rejection_is_still_a_streaming_capability_failure() {
        for message in [
            "model does not support streaming",
            "streaming is not supported",
            "unsupported streaming",
        ] {
            assert_eq!(
                classify_provider_failure_class(
                    message,
                    ProviderFailureStage::Connect,
                    Some(400),
                    None
                ),
                ProviderFailureClass::UnsupportedStreaming,
            );
        }
    }
}

/// Read a numeric retry interval from already-lowercased adapter text.
pub fn extract_retry_after_ms(message_lower: &str) -> Option<u64> {
    let marker = "retry-after";
    let index = message_lower.find(marker)?;
    let rest = &message_lower[index + marker.len()..];
    let seconds = rest
        .chars()
        .skip_while(|ch| !ch.is_ascii_digit())
        .take_while(|ch| ch.is_ascii_digit())
        .collect::<String>();
    let secs = seconds.parse::<u64>().ok()?;
    Some(secs.saturating_mul(1000))
}

#[cfg(test)]
mod native_stream_privacy_tests {
    use super::*;
    #[test]
    fn unknown_native_type_is_safe_rejection_without_invented_provider_code() {
        let error: anyhow::Error =
            AnthropicStreamError::from_type(Some("credential=secret")).into();
        let classification = classify_stream_error(&error).unwrap();
        assert_eq!(classification.class, ProviderFailureClass::ProviderRejected);
        assert!(classification.provider_code.is_none());
        assert!(classification.http_status.is_none());
        assert!(!format!("{error:?}").contains("secret"));
        let chat = native_chat_error("unrecognized private payload", None);
        assert_eq!(
            classify_stream_error(&chat).unwrap().class,
            ProviderFailureClass::ProviderRejected
        );
        assert!(!format!("{chat:?}").contains("private"));
    }
}
