//! Image operation responses stay out of provider history and tool channels.
use crate::{ProviderResponseLimits, ProviderTimeoutPolicy, TokenUsage};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use pioneer_protocol::{ProviderModelCapabilities, ProviderModelInfo};
use serde_json::Value;

/// Only structured operation/output evidence. Accepting an image input or
/// advertising vision says nothing about generating an image.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct ImageFacts {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input: Vec<String>,
    pub output: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_input_images: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_images: Option<u64>,
    #[serde(default)]
    pub unavailable: bool,
    #[serde(default)]
    pub deprecated: bool,
    /// Identifies the public catalog input, never an inference URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

impl ImageFacts {
    pub(crate) fn from_listing(raw: &Value, dedicated: bool) -> Self {
        let mut facts = Self::from_metadata(raw);
        if dedicated && facts.output.is_empty() {
            facts.output.push("image".into());
        }
        facts
    }

    pub(crate) fn from_metadata(raw: &Value) -> Self {
        let modalities = |field: &str| -> Vec<String> {
            let snake = format!("{field}_modalities");
            let camel = format!("{field}Modalities");
            let caps = &raw["capabilities"];
            [
                &raw["modalities"][field],
                &raw[snake.as_str()],
                &raw[camel.as_str()],
                &raw["architecture"][snake.as_str()],
                &caps["modalities"][field],
                &caps[snake.as_str()],
                &caps[camel.as_str()],
            ]
            .into_iter()
            .find_map(|value| {
                let list = value.as_array()?;
                if list.is_empty() {
                    return None;
                }
                list.iter()
                    .map(|s| {
                        s.as_str()
                            .or_else(|| s["type"].as_str())
                            .map(str::to_ascii_lowercase)
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .or_else(|| {
                let (input, output) = raw["architecture"]["modality"].as_str()?.split_once("->")?;
                let side = if field == "input" { input } else { output };
                Some(
                    side.split('+')
                        .map(|item| item.trim().to_ascii_lowercase())
                        .collect(),
                )
            })
            .unwrap_or_default()
        };
        let mut output = modalities("output");
        let generation = [
            &raw["image_generation"],
            &raw["imageGeneration"],
            &raw["supports_image_generation"],
            &raw["supportsImageGeneration"],
            &raw["capabilities"]["image_generation"],
            &raw["capabilities"]["supports_image_generation"],
            &raw["capabilities"]["supportsImageGeneration"],
            &raw["capabilities"]["imageGeneration"],
            &raw["capabilities"]["supports"]["image_generation"],
        ]
        .into_iter()
        .filter_map(Value::as_bool)
        .reduce(|a, b| a && b);
        let has_endpoint = |suffix: &str| {
            raw["supported_endpoints"].as_array().is_some_and(|routes| {
                routes
                    .iter()
                    .any(|route| route.as_str().is_some_and(|p| p.ends_with(suffix)))
            })
        };
        let edits = has_endpoint("/images/edits");
        let generations = has_endpoint("/images/generations");
        let edit_only = (edits && !generations)
            || ["type", "task", "sub_type", "pipeline_tag", "mode"]
                .iter()
                .any(|key| {
                    matches!(
                        raw[*key].as_str(),
                        Some("image_edit" | "image-to-image" | "image_to_image")
                    )
                });
        if output.is_empty()
            && (generation == Some(true)
                || raw["type"] == "image"
                || ["type", "task", "sub_type", "pipeline_tag"]
                    .iter()
                    .any(|key| {
                        matches!(
                            raw[*key].as_str(),
                            Some("image_generation" | "text-to-image" | "text_to_image")
                        )
                    })
                || raw["capabilities"].as_array().is_some_and(|values| {
                    values
                        .iter()
                        .any(|v| matches!(v.as_str(), Some("image_generation" | "text-to-image")))
                })
                || raw["supportedGenerationMethods"]
                    .as_array()
                    .is_some_and(|methods| methods.iter().any(|method| method == "generateImages"))
                || generations
                || edits
                || edit_only)
        {
            output.push("image".into());
        }
        // OpenRouter publishes both an operation range and a nested input
        // contract. Intersect them so a required reference is never optional.
        let references = raw["input_modalities"]
            .as_array()
            .and_then(|items| items.iter().find(|item| item["type"] == "image"))
            .and_then(|item| item.pointer("/supported_inputs/references"));
        let ranges = [
            raw.pointer("/supported_parameters/input_references"),
            references,
        ];
        let mut min_input_images = ranges
            .iter()
            .flatten()
            .filter_map(|v| v["min"].as_u64())
            .max();
        let parameters = &raw["supported_parameters"];
        let supports = |key: &str| {
            parameters
                .get(key)
                .is_some_and(|v| v.as_bool() != Some(false) && !v.is_null())
                || parameters
                    .as_array()
                    .is_some_and(|keys| keys.iter().any(|v| v == key))
        };
        let multiple = supports("reference_images") || supports("input_references");
        let single = supports("image_url") && !multiple;
        let max_input_images = ranges
            .iter()
            .flatten()
            .filter_map(|v| v["max"].as_u64())
            .min()
            .or_else(|| {
                raw.pointer("/model_spec/constraints/maxInputImages")
                    .and_then(Value::as_u64)
            })
            .or_else(|| {
                (raw.pointer("/model_spec/constraints/combineImages") == Some(&Value::Bool(false)))
                    .then_some(1)
            })
            .or_else(|| single.then_some(1));
        let mut input = modalities("input");
        if edit_only {
            min_input_images = Some(min_input_images.unwrap_or(0).max(1));
        }
        if input.is_empty()
            && (edits
                || edit_only
                || multiple
                || min_input_images.is_some()
                || max_input_images.is_some())
        {
            input.push("text".into());
            if max_input_images != Some(0) {
                input.push("image".into());
            }
        }
        if !input.is_empty()
            && !input.iter().any(|v| v == "text")
            && input.iter().any(|v| v == "image")
        {
            min_input_images = Some(min_input_images.unwrap_or(0).max(1));
        }
        let unsupported_format = raw
            .pointer("/supported_parameters/output_format/values")
            .and_then(Value::as_array)
            .is_some_and(|formats| {
                !formats.is_empty()
                    && !formats
                        .iter()
                        .any(|f| matches!(f.as_str(), Some("png" | "jpeg" | "jpg" | "webp")))
            });
        let batch_only = raw["endpoints"].as_array().is_some_and(|routes| {
            !routes.is_empty()
                && routes.iter().all(|route| {
                    route
                        .as_str()
                        .is_some_and(|path| path.ends_with("/batches"))
                })
        });
        let deprecated = raw["deprecated"] == true || raw["status"] == "deprecated";
        let unavailable = generation == Some(false)
            || min_input_images
                .zip(max_input_images)
                .is_some_and(|(min, max)| min > max)
            || unsupported_format
            || batch_only
            || raw["active"] == false
            || raw["available"] == false
            || matches!(
                raw["status"].as_str(),
                Some("inactive" | "unavailable" | "disabled" | "retired" | "deleted" | "removed")
            )
            || ["type", "task", "sub_type", "pipeline_tag"]
                .iter()
                .any(|key| {
                    matches!(
                        raw[*key].as_str(),
                        Some("image-to-text" | "image-to-video" | "image_upscale")
                    )
                });
        Self {
            input,
            min_input_images,
            max_input_images,
            output,
            unavailable,
            deprecated,
            source: None,
        }
    }

    pub(crate) fn image_output(&self) -> bool {
        self.output
            .iter()
            .any(|kind| kind.eq_ignore_ascii_case("image"))
    }

    pub(crate) fn apply(self, model: &mut ProviderModelInfo) {
        if self.deprecated && model.lifecycle_status.is_none() {
            model.lifecycle_status = Some("deprecated".into());
        }
        if self.unavailable {
            model.active = Some(false);
        }
        model.capabilities.min_input_images = self.min_input_images;
        model.capabilities.max_input_images = self.max_input_images;
        if !self.input.is_empty() {
            model.capabilities.input_modalities = Some(self.input);
        }
        if !self.output.is_empty() {
            model.capabilities.output_modalities = Some(self.output);
        }
    }
}

/// Apply a transport ceiling without claiming the model takes references.
pub(crate) fn limit_references(models: &mut [ProviderModelInfo], ceiling: u64) {
    for model in models {
        let max = &mut model.capabilities.max_input_images;
        *max = Some(max.unwrap_or(ceiling).min(ceiling));
    }
}

/// Read the authenticated model list without applying the chat adapter's
/// text-only filtering. No catalog entry can add an absent model to this list.
pub(crate) async fn list(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
    dedicated_image_list: bool,
) -> Result<Vec<ProviderModelInfo>> {
    let response = crate::http::non_stream_request(request, policy)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(crate::http::provider_api_error(response, provider).await);
    }
    let data: Value =
        crate::http::read_response_json_bounded(response, Default::default(), "image_models")
            .await?;
    let rows = data
        .as_array()
        .or_else(|| data["data"].as_array())
        .or_else(|| data["models"].as_array())
        .context("Invalid image model list")?;
    Ok(rows
        .iter()
        .filter_map(|raw| {
            let id = raw["id"].as_str()?.trim();
            if id.is_empty() {
                return None;
            }
            // General lists may include batch-only or chat-only
            // routes. Never infer an Images endpoint against an explicit list.
            if !dedicated_image_list
                && raw["supported_endpoints"].as_array().is_some_and(|routes| {
                    !routes.is_empty()
                        && !routes.iter().any(|route| {
                            route.as_str().is_some_and(|path| {
                                path.ends_with("/images/generations")
                                    || path.ends_with("/images/edits")
                            })
                        })
                })
            {
                return None;
            }
            Some(listed_model_info(raw, id, provider, dedicated_image_list))
        })
        .collect())
}

pub(crate) fn model_info(raw: &Value, id: &str, provider: &str) -> ProviderModelInfo {
    listed_model_info(raw, id, provider, false)
}

fn listed_model_info(raw: &Value, id: &str, provider: &str, dedicated: bool) -> ProviderModelInfo {
    let mut info = ProviderModelInfo {
        id: id.to_owned(),
        provider: provider.into(),
        name: raw["displayName"]
            .as_str()
            .or_else(|| raw["name"].as_str())
            .map(str::to_owned),
        description: raw["description"].as_str().map(str::to_owned),
        owned_by: raw["owned_by"].as_str().map(str::to_owned),
        created: raw["created"].as_i64(),
        active: raw["active"].as_bool(),
        lifecycle_status: raw["status"].as_str().map(str::to_owned),
        service_modes: None,
        context_authority: None,
        context_tiers: None,
        family: None,
        limits: Default::default(),
        capabilities: ProviderModelCapabilities::default(),
        transcription: None,
        pricing: None,
    };
    ImageFacts::from_listing(raw, dedicated).apply(&mut info);
    info
}

/// A model resolved for this specific connection, including native routing facts.
pub struct ImageGenerationRequest {
    pub model: ProviderModelInfo,
    pub prompt: String,
    pub images: Vec<ImageReference>,
}

/// Deliberately neither Debug nor Serialize. Only the provider codec builds
/// a wire payload. Thread history retains the pinned artifact references.
pub struct ImageReference {
    pub(crate) mime: String,
    pub(crate) data: String,
}

impl ImageReference {
    pub(crate) fn from_bytes(mime: &str, bytes: &[u8]) -> Result<Self> {
        let format = image::guess_format(bytes).context("Invalid source image")?;
        ensure!(
            matches!(
                format,
                image::ImageFormat::Png | image::ImageFormat::Jpeg | image::ImageFormat::WebP
            ) && format.to_mime_type() == mime,
            "Use PNG, JPEG or WebP source images"
        );
        let (width, height) = image::ImageReader::with_format(std::io::Cursor::new(bytes), format)
            .into_dimensions()
            .context("Invalid source image dimensions")?;
        ensure!(width > 0 && height > 0, "Invalid source image dimensions");
        Ok(Self {
            mime: mime.into(),
            data: STANDARD.encode(bytes),
        })
    }

    pub(crate) fn data_url(&self) -> String {
        format!("data:{};base64,{}", self.mime, self.data)
    }
}

impl ImageGenerationRequest {
    pub async fn prepare(
        provider: &str,
        model: ProviderModelInfo,
        prompt: String,
        images: Vec<crate::MessageAttachment>,
    ) -> Result<Self> {
        model
            .capabilities
            .validate_image_inputs(!prompt.trim().is_empty(), images.len())
            .map_err(anyhow::Error::msg)?;
        let images = crate::attachments::image_references(provider.to_owned(), images).await?;
        Ok(Self {
            model,
            prompt,
            images,
        })
    }

    pub(crate) fn openai_payload(&self, model: &str) -> (&'static str, Value) {
        let mut body = serde_json::json!({"model": model, "n": 1});
        if !self.prompt.is_empty() {
            body["prompt"] = Value::String(self.prompt.clone());
        }
        if self.images.is_empty() {
            ("generations", body)
        } else {
            body["images"] = Value::Array(
                self.images
                    .iter()
                    .map(|image| serde_json::json!({"image_url":image.data_url()}))
                    .collect(),
            );
            ("edits", body)
        }
    }

    pub(crate) fn reference_parts(&self) -> Vec<Value> {
        self.images
            .iter()
            .map(|image| {
                serde_json::json!({
                    "type":"image_url", "image_url":{"url":image.data_url()}
                })
            })
            .collect()
    }
}

/// Transient bytes. Storage and delivery belong to the turn output service.
pub struct ImageGenerationResponse {
    pub bytes: Vec<u8>,
    pub mime: &'static str,
    pub extension: &'static str,
    pub usage: Option<TokenUsage>,
}

pub(crate) async fn send(
    request: reqwest::RequestBuilder,
    policy: ProviderTimeoutPolicy,
    provider: &str,
) -> Result<crate::GenerationResult<ImageGenerationResponse>> {
    let response = crate::http::non_stream_request(request, policy)
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(crate::http::provider_api_error(response, provider).await);
    }
    read(response, provider).await
}

pub(crate) async fn read(
    response: reqwest::Response,
    provider: &str,
) -> Result<crate::GenerationResult<ImageGenerationResponse>> {
    read_immediate(response, provider)
        .await
        .map(crate::GenerationResult::Completed)
}

async fn read_immediate(
    response: reqwest::Response,
    provider: &str,
) -> Result<ImageGenerationResponse> {
    if response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|mime| mime.starts_with("image/"))
    {
        let bytes =
            crate::http::read_response_bytes_bounded(response, 24 * 1024 * 1024, "generated_image")
                .await?;
        return from_bytes(provider, &Value::Null, bytes);
    }
    let data: Value = crate::http::read_response_json_bounded(
        response,
        ProviderResponseLimits {
            max_transport_bytes: 32 * 1024 * 1024,
            ..Default::default()
        },
        "image_generation",
    )
    .await?;
    if inline_data(&data).is_none()
        && let Some(url) = result_url(&data)
    {
        let bytes = download(provider, url).await.map_err(|_| {
            anyhow::anyhow!(
                "The generated image URL could not be fetched under the attachment policy"
            )
        })?;
        return from_bytes(provider, &data, bytes);
    }
    decode(provider, &data)
}

// A signed result URL is untrusted. Use the workspace's existing attachment
// policy, public pinned addresses and an isolated client without credentials.
// Do not copy signed query parameters into diagnostics, history or artifacts.
async fn download(provider: &str, raw: &str) -> Result<Vec<u8>> {
    use crate::attachments::{default_attachment_pipeline_config, security};
    let mut policy = default_attachment_pipeline_config().security;
    policy.dry_run = false;
    policy.allow_private_network = false;
    policy.allow_http = false;
    let url = security::parse_and_validate_url(provider, raw, &policy)?;
    let host = url.host_str().context("No image host")?.to_owned();
    let (name, domain, port, rule) = (
        provider.to_owned(),
        host.clone(),
        url.port_or_known_default(),
        policy.clone(),
    );
    let addresses = tokio::task::spawn_blocking(move || {
        security::resolve_and_validate_host_addresses(&name, &domain, port, &rule)
    })
    .await??;
    let client = reqwest::Client::builder()
        .no_proxy()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_millis(
            policy.url_fetch_timeout_ms.max(1),
        ))
        .resolve_to_addrs(&host, &addresses)
        .build()?;
    let response = client.get(url).send().await?;
    security::validate_connected_peer(
        provider,
        response.remote_addr().context("Missing image peer")?,
        &addresses,
        &policy,
    )?;
    ensure!(response.status().is_success(), "Image fetch failed");
    crate::http::read_response_bytes_bounded(
        response,
        policy.url_fetch_max_bytes.min(24 * 1024 * 1024),
        "generated_image",
    )
    .await
}

fn result_url(data: &Value) -> Option<&str> {
    [
        "/data/0/url",
        "/images/0/url",
        "/choices/0/message/images/0/image_url/url",
    ]
    .into_iter()
    .find_map(|path| data.pointer(path)?.as_str())
    .or_else(|| {
        data.pointer("/choices/0/message/content")?
            .as_array()?
            .iter()
            .find_map(|item| item.pointer("/image_url/url")?.as_str())
    })
    .or_else(|| {
        data.pointer("/images/0")?
            .as_str()
            .filter(|s| s.starts_with("https://"))
    })
}

fn inline_data(data: &Value) -> Option<&str> {
    fn inline_url(s: &str) -> Option<&str> {
        s.strip_prefix("data:image/")?
            .split_once(";base64,")
            .map(|(_, body)| body)
    }
    if let Some(body) = result_url(data).and_then(inline_url) {
        return Some(body);
    }
    for path in [
        "/data/0/b64_json",
        "/images/0/b64_json",
        "/artifacts/0/base64",
        "/predictions/0/bytesBase64Encoded",
        "/images/0",
        "/image",
    ] {
        if let Some(s) = data.pointer(path).and_then(Value::as_str)
            && !s.starts_with("https://")
        {
            return Some(inline_url(s).unwrap_or(s));
        }
    }
    for path in [
        "/candidates/0/content/parts",
        "/choices/0/message/multi_mod_content",
        "/choices/0/message/content",
        "/content",
        "/output",
    ] {
        for part in data
            .pointer(path)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if part["thought"] == true {
                continue;
            }
            if let Some(body) = part
                .pointer("/inlineData/data")
                .or_else(|| part.pointer("/inline_data/data"))
                .and_then(Value::as_str)
            {
                return Some(body);
            }
            if part["type"] == "image_generation_call" {
                return part["result"].as_str();
            }
            if part["type"] == "image" && part["source"]["type"] == "base64" {
                return part["source"]["data"].as_str();
            }
        }
    }
    None
}

fn decode(provider: &str, data: &Value) -> Result<ImageGenerationResponse> {
    let encoded = inline_data(data)
        .context("The provider returned no image. Try another prompt or model.")?;
    let bytes = STANDARD
        .decode(encoded)
        .context("Invalid generated image data")?;
    from_bytes(provider, data, bytes)
}

fn from_bytes(provider: &str, data: &Value, bytes: Vec<u8>) -> Result<ImageGenerationResponse> {
    ensure!(
        bytes.len() <= 24 * 1024 * 1024,
        "Generated image is too large"
    );
    let format = image::guess_format(&bytes)?;
    let (mime, extension) = match format {
        image::ImageFormat::Png => ("image/png", "png"),
        image::ImageFormat::Jpeg => ("image/jpeg", "jpg"),
        image::ImageFormat::WebP => ("image/webp", "webp"),
        _ => anyhow::bail!("Unsupported generated image type"),
    };
    let (w, h) =
        image::ImageReader::with_format(std::io::Cursor::new(&bytes), format).into_dimensions()?;
    ensure!(
        w > 0 && h > 0 && w <= 16384 && h <= 16384 && u64::from(w) * u64::from(h) <= 40_000_000,
        "Invalid generated image dimensions"
    );
    let u = data.get("usage").or_else(|| data.get("usageMetadata"));
    let usage = u.map(|usage| TokenUsage {
        raw_usage: Some(crate::usage::bounded_usage(usage)),
        input_tokens: ["input_tokens", "prompt_tokens", "promptTokenCount"]
            .iter()
            .find_map(|key| usage[*key].as_u64()),
        output_tokens: ["output_tokens", "completion_tokens", "candidatesTokenCount"]
            .iter()
            .find_map(|key| usage[*key].as_u64()),
        reported_total_tokens: usage["total_tokens"]
            .as_u64()
            .or_else(|| usage["totalTokenCount"].as_u64()),
        provider: Some(provider.to_owned()),
        api: Some("image_generation".into()),
        ..Default::default()
    });
    Ok(ImageGenerationResponse {
        bytes,
        mime,
        extension,
        usage,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn generation_needs_structured_evidence_and_respects_negatives() {
        for raw in [
            json!({"modalities":{"output":["IMAGE"]}}),
            json!({"architecture":{"modality":"text+image->text+image"}}),
            json!({"capabilities":{"image_generation":true}}),
            json!({"type":"image", "sub_type":"image-to-image"}),
            json!({"type":"image","input_modalities":[{"type":"text"},{"type":"image","supported_inputs":{"references":{"min":1}}}]}),
            json!({"type":"image"}),
            json!({"type":"image","status":"deprecated"}),
            json!({"supported_endpoints":["/v1/images/generations"]}),
        ] {
            let facts = ImageFacts::from_metadata(&raw);
            assert!(facts.image_output() && !facts.unavailable);
        }
        for raw in [
            json!({"id":"image-generator", "name":"paint", "vision":true}),
            json!({"capabilities":{"vision":true}, "input_modalities":["image"]}),
            json!({"architecture":{"modality":"text+image->text"}}),
            json!({"type":"image", "output_modalities":["text"]}),
            json!({"outputModalities":["image"], "capabilities":{"image_generation":false}}),
            json!({"supports_image_generation":false,"image_generation":true}),
            json!({"type":"image","status":"retired"}),
            json!({"type":"image","endpoints":["/api/v1/batches"]}),
            json!({"type":"image","supported_parameters":{"output_format":{"values":["svg"]}}}),
        ] {
            let facts = ImageFacts::from_metadata(&raw);
            assert!(!facts.image_output() || facts.unavailable);
        }
    }

    #[test]
    fn reference_ranges_preserve_prompt_only_edit_only_and_image_only_models() {
        let facts = |raw| listed_model_info(&raw, "test", "fixture", true).capabilities;
        let prompt = facts(json!({"input_modalities":["text"]}));
        assert!(prompt.validate_image_inputs(true, 0).is_ok());
        assert!(prompt.validate_image_inputs(true, 1).is_err());
        let optional = facts(json!({
            "input_modalities":[{"type":"text"},{"type":"image","supported_inputs":{"references":{"min":0,"max":14}}}],
            "supported_parameters":{"input_references":{"min":0,"max":10}}
        }));
        for count in [0, 1, 2, 10] {
            assert!(optional.validate_image_inputs(true, count).is_ok());
        }
        assert!(optional.validate_image_inputs(true, 11).is_err());
        assert!(optional.validate_image_inputs(false, 1).is_err());
        let edit = facts(json!({"architecture":{"input_modalities":["image","text"]},
            "supported_parameters":{"input_references":{"min":1,"max":3}}}));
        assert!(edit.validate_image_inputs(true, 0).is_err());
        assert!(edit.validate_image_inputs(true, 2).is_ok());
        let only = facts(
            json!({"input_modalities":[{"type":"image","supported_inputs":{"references":{"min":1,"max":1}}}]}),
        );
        assert!(only.validate_image_inputs(false, 1).is_ok());
        assert!(only.validate_image_inputs(true, 1).is_err());
        assert!(only.validate_image_inputs(false, 0).is_err());
        assert!(only.validate_image_inputs(false, 2).is_err());
    }

    #[tokio::test]
    async fn source_images_require_recognized_bytes_and_matching_integrity() {
        let png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
        let mut source = crate::MessageAttachment::from_path("unused", "image/png");
        source.source = crate::AttachmentDataSource::Bytes {
            base64_data: png.into(),
        };
        let model = listed_model_info(
            &json!({"input_modalities":["text","image"]}),
            "fixture",
            "fixture",
            true,
        );
        let prepare = |item| {
            ImageGenerationRequest::prepare("fixture", model.clone(), "edit".into(), vec![item])
        };
        let request = prepare(source.clone()).await.unwrap();
        assert_eq!(request.images[0].data, png);
        source.sha256 = Some("0".repeat(64));
        assert!(prepare(source.clone()).await.is_err());
        source.sha256 = None;
        source.source = crate::AttachmentDataSource::Bytes {
            base64_data: STANDARD.encode(b"not an image"),
        };
        assert!(prepare(source).await.is_err());
    }

    #[tokio::test]
    async fn native_image_routes_use_the_selected_connection_and_never_submit_a_chat_request() {
        use crate::Provider;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        for (list_path, generate_path, router, count, prompt) in [
            ("/v1/images/models", "/v1/images", true, 0, "red kite"),
            ("/v1/images/models", "/v1/images", true, 2, "red kite"),
            ("/v1/images/models", "/v1/images", true, 1, ""),
            ("/v1/models", "/v1/images/generations", false, 0, "red kite"),
            ("/v1/models", "/v1/images/edits", false, 2, "red kite"),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}/v1", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                for (verb, path) in [("GET", list_path), ("POST", generate_path)] {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut socket = BufReader::new(socket);
                    let mut first = String::new();
                    socket.read_line(&mut first).await.unwrap();
                    assert!(first.starts_with(&format!("{verb} {path} HTTP/")));
                    let mut length = 0usize;
                    let mut authorized = false;
                    loop {
                        let mut line = String::new();
                        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                        if line.trim().is_empty() {
                            break;
                        }
                        let line = line.to_ascii_lowercase();
                        authorized |= line.trim() == "authorization: bearer fixture";
                        if let Some(value) = line.strip_prefix("content-length:") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                    assert!(authorized);
                    let body = if verb == "GET" {
                        let input = if prompt.is_empty() {json!(["image"])} else {json!(["text","image"])};
                        json!({"data":[{"id":"new-id","input_modalities":input,
                            "output_modalities":[{"type":"image"},{"type":"text"}]}]})
                    } else {
                        let mut bytes = vec![0; length];
                        socket.read_exact(&mut bytes).await.unwrap();
                        let sent: Value = serde_json::from_slice(&bytes).unwrap();
                        assert_eq!(sent["model"], "new-id");
                        assert_eq!(sent.get("prompt").and_then(Value::as_str), (!prompt.is_empty()).then_some(prompt));
                        let key = if router {"input_references"} else {"images"};
                        if count == 0 {
                            assert!(sent.get(key).is_none());
                        } else {
                            let inputs = sent[key].as_array().unwrap();
                            assert_eq!(inputs.len(),count);
                            for (index,part) in inputs.iter().enumerate() {
                                let url = format!("data:image/png;base64,{}", STANDARD.encode([index as u8]));
                                if router {
                                    assert_eq!(part, &json!({"type":"image_url","image_url":{"url":url}}));
                                } else {
                                    assert_eq!(part, &json!({"image_url":url}));
                                }
                            }
                        }
                        assert!(sent.get("messages").is_none());
                        assert!(sent.get("tools").is_none());
                        assert_eq!(sent.get("response_format").and_then(Value::as_str), router.then_some("b64_json"));
                        let image = json!({"b64_json":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="});
                        if router { json!({"data":[image],"usage":{"cost":0.04}}) }
                        else { json!({"data":[image],"usage":{"input_tokens":4}}) }
                    }.to_string();
                    socket.get_mut().write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
                }
            });
            let provider: Box<dyn Provider> = if router {
                Box::new(crate::providers::OpenRouterProvider::with_base_url(
                    "fixture", base,
                ))
            } else {
                Box::new(crate::providers::OpenAiProvider::with_base_url(
                    "fixture", base,
                ))
            };
            let mut models = provider
                .list_models_for_selection(pioneer_protocol::ModelPurpose::Image)
                .await
                .unwrap();
            assert_eq!(models.len(), 1);
            let result = provider
                .generate_image(ImageGenerationRequest {
                    model: models.remove(0),
                    prompt: prompt.into(),
                    images: (0..count)
                        .map(|index| ImageReference {
                            mime: "image/png".into(),
                            data: STANDARD.encode([index as u8]),
                        })
                        .collect(),
                })
                .await
                .unwrap();
            let crate::GenerationResult::Completed(image) = result else {
                panic!("expected image")
            };
            assert_eq!(image.mime, "image/png");
            let usage = image.usage.unwrap();
            if router {
                assert_eq!(usage.raw_usage.unwrap()["cost"], json!(0.04));
            } else {
                assert_eq!(usage.input_tokens, Some(4));
            }
            server.await.unwrap();
        }
    }

    #[test]
    fn decodes_inline_png_from_each_envelope() {
        let png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
        for (provider, payload) in [
            ("openai", json!({"data":[{"b64_json":png}]})),
            ("bedrock", json!({"images":[png]})),
            (
                "vercel-ai-gateway",
                json!({"images":[format!("data:image/png;base64,{png}")]}),
            ),
            ("nvidia", json!({"artifacts":[{"base64":png}]})),
            ("ollama", json!({"image":png})),
            (
                "aihubmix",
                json!({"choices":[{"message":{"multi_mod_content":[{"inlineData":{"data":png}}]}}]}),
            ),
            ("future-api", json!({"data":[{"b64_json":png}]})),
            (
                "openrouter",
                json!({"choices":[{"message":{"images":[{"image_url":{"url":format!("data:image/png;base64,{png}")}}]}}]}),
            ),
            (
                "gemini",
                json!({"candidates":[{"content":{"parts":[{"text":"caption"},{"inlineData":{"data":png}}]}}]}),
            ),
            (
                "gemini",
                json!({"predictions":[{"bytesBase64Encoded":png}]}),
            ),
        ] {
            let result = decode(provider, &payload).unwrap();
            assert_eq!(result.mime, "image/png");
            assert_eq!(result.bytes, STANDARD.decode(png).unwrap());
        }
    }

    #[test]
    fn inline_decoder_rejects_links_and_text() {
        assert!(decode("openai", &json!({"data":[{"url":"https://example.org/1"}]})).is_err());
        assert!(decode("openrouter", &json!({"choices":[{"message":{"images":[{"image_url":{"url":"https://example.org/2"}}]}}]})).is_err());
        assert!(decode("openai", &json!({"data":[{"b64_json":"dGV4dA=="}]})).is_err());
    }
}
